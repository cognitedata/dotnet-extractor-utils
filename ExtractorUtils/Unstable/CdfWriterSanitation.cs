using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using Cognite.Extensions;
using CogniteSdk;
using CogniteSdk.Alpha;
using Microsoft.Extensions.Logging;

namespace Cognite.Extractor.Utils.Unstable
{
    /// <summary>
    /// Sanitation of CDF writer payloads, mirroring what <see cref="CogniteDestination"/> does before writing directly
    /// to CDF. The CDF writer does not clean anything, so a single invalid data point would fail the whole operation.
    /// </summary>
    /// <remarks>
    /// Only what the payload types describe can be checked: external ids and data points. The properties of
    /// upserts are untyped and shaped by the mapping bound to the task, so limits on those, like name and metadata
    /// of a time series, are the responsibility of whoever builds them.
    /// </remarks>
    internal static class CdfWriterSanitation
    {
        /// <summary>
        /// Whether the external id is within the limits of CDF. External ids are never truncated, since that
        /// would change which instance is written.
        /// </summary>
        public static bool IsValidExternalId(string? externalId)
        {
            if (externalId == null) return true;
            return externalId.Length <= Sanitation.ExternalIdMax
                && Encoding.UTF8.GetByteCount(externalId) <= Sanitation.ExternalIdMaxBytes;
        }

        /// <summary>
        /// Sanitize the tasks of a payload. The input is not modified.
        /// </summary>
        /// <param name="tasks">Validated tasks</param>
        /// <param name="mode"><c>Clean</c> repairs data points where possible and removes the rest, <c>Remove</c>
        /// removes everything that does not fit, <c>None</c> returns the input.</param>
        /// <param name="nanReplacement">Replacement for NaN values of numeric data points, which are removed
        /// if this is null</param>
        /// <param name="logger">Logger to report removed items to</param>
        /// <returns>Tasks that can be sent. Items, resources and tasks that end up empty are left out, so this
        /// is empty if nothing is left.</returns>
        public static List<CdfWriterTaskData> Sanitize(
            List<CdfWriterTaskData> tasks,
            SanitationMode mode,
            double? nanReplacement,
            ILogger logger)
        {
            if (mode == SanitationMode.None) return tasks;
            var clean = mode == SanitationMode.Clean;
            var stats = new Stats();

            var result = new List<CdfWriterTaskData>();
            foreach (var task in tasks)
            {
                var sanitized = new CdfWriterTaskData { TaskId = task.TaskId };
                foreach (var resource in task.Resources!)
                {
                    var ops = resource.Value;
                    var upsert = FilterIds(ops.Upsert, i => i.ExternalId, stats);
                    var delete = FilterIds(ops.Delete, i => i.ExternalId, stats);
                    var datapoints = SanitizeDatapoints(ops.Datapoints, clean, nanReplacement, stats);
                    if (upsert == null && delete == null && datapoints == null) continue;
                    sanitized.AddResource(resource.Key, new CdfWriterResourceOperations
                    {
                        Upsert = upsert,
                        Delete = delete,
                        Datapoints = datapoints,
                    });
                }
                if (sanitized.Resources != null && sanitized.Resources.Count > 0) result.Add(sanitized);
            }

            stats.Log(logger);
            return result;
        }

        private sealed class Stats
        {
            public int BadIds;
            public string? FirstBadId;
            public int DroppedPoints;
            public string? FirstDroppedSeries;
            public int ChangedPoints;

            public void Log(ILogger logger)
            {
                if (BadIds > 0)
                {
                    logger.LogWarning(
                        "Skipped {Count} items in the CDF writer payload with an external id longer than {Max} characters or {MaxBytes} bytes, " +
                        "for example '{Id}'",
                        BadIds, Sanitation.ExternalIdMax, Sanitation.ExternalIdMaxBytes, Shorten(FirstBadId));
                }
                if (DroppedPoints > 0)
                {
                    logger.LogWarning(
                        "Skipped {Count} data points that CDF would reject, for example for '{Id}'",
                        DroppedPoints, Shorten(FirstDroppedSeries));
                }
                if (ChangedPoints > 0)
                {
                    logger.LogDebug("Cleaned {Count} data points so that CDF accepts them", ChangedPoints);
                }
            }

            private static string Shorten(string? id)
            {
                if (id == null) return "";
                return id.Length > 50 ? id.Substring(0, 50) + "..." : id;
            }
        }

        private static List<T>? FilterIds<T>(IEnumerable<T>? items, Func<T, string?> id, Stats stats)
        {
            if (items == null) return null;
            var result = new List<T>();
            foreach (var item in items)
            {
                var externalId = id(item);
                if (IsValidExternalId(externalId))
                {
                    result.Add(item);
                    continue;
                }
                stats.BadIds++;
                stats.FirstBadId ??= externalId;
            }
            return result.Count > 0 ? result : null;
        }

        private static List<CdfWriterDatapointsItem>? SanitizeDatapoints(
            IEnumerable<CdfWriterDatapointsItem>? items,
            bool clean,
            double? nanReplacement,
            Stats stats)
        {
            if (items == null) return null;
            var result = new List<CdfWriterDatapointsItem>();
            foreach (var item in FilterIds(items, i => i.ExternalId, stats) ?? new List<CdfWriterDatapointsItem>())
            {
                var points = new List<CdfWriterDatapoint>();
                foreach (var point in item.Datapoints!)
                {
                    var cleaned = CleanPoint(item.Type!, point, clean, nanReplacement);
                    if (cleaned == null)
                    {
                        stats.DroppedPoints++;
                        stats.FirstDroppedSeries ??= item.ExternalId;
                        continue;
                    }
                    if (!ReferenceEquals(cleaned, point)) stats.ChangedPoints++;
                    points.Add(cleaned);
                }
                if (points.Count == 0) continue;
                result.Add(new CdfWriterDatapointsItem { ExternalId = item.ExternalId, Type = item.Type, Datapoints = points });
            }
            return result.Count > 0 ? result : null;
        }

        /// <summary>
        /// Clean a single data point, following the rules of <see cref="Sanitation.CleanDataPointsRequest"/>.
        /// Values of bad points are not checked, since they may be missing.
        /// </summary>
        /// <returns>The same point if nothing changed, a repaired copy, or null if it must be skipped</returns>
        internal static CdfWriterDatapoint? CleanPoint(string type, CdfWriterDatapoint point, bool clean, double? nanReplacement)
        {
            if (point.Timestamp < CogniteUtils.TimestampMin || point.Timestamp > CogniteUtils.TimestampMax) return null;
            var bad = point.Status?.IsBad ?? false;
            var value = point.Value;
            var missing = value == null || value is MultiValue.Null;

            switch (type)
            {
                case "numeric":
                    {
                        if (missing) return bad ? point : clean ? With(point, MultiValue.Create(0.0), point.StringValue) : null;
                        double number;
                        if (value is MultiValue.Double d) number = d.Value;
                        else if (value is MultiValue.Long l) number = l.Value;
                        else return null;
                        if (bad) return point;
                        if (double.IsNaN(number))
                        {
                            return clean && nanReplacement.HasValue ? With(point, MultiValue.Create(nanReplacement.Value), point.StringValue) : null;
                        }
                        if (number > CogniteUtils.NumericValueMax || number < CogniteUtils.NumericValueMin)
                        {
                            if (!clean) return null;
                            return With(point, MultiValue.Create(number > 0 ? CogniteUtils.NumericValueMax : CogniteUtils.NumericValueMin), point.StringValue);
                        }
                        return point;
                    }
                case "string":
                    {
                        if (missing) return bad ? point : clean ? With(point, MultiValue.Create(""), point.StringValue) : null;
                        if (!(value is MultiValue.String s)) return null;
                        if (Encoding.UTF8.GetByteCount(s.Value ?? "") <= CogniteUtils.TimeSeriesStringBytesMax) return point;
                        return clean
                            ? With(point, MultiValue.Create(s.Value.TruncateBytes(CogniteUtils.TimeSeriesStringBytesMax) ?? ""), point.StringValue)
                            : null;
                    }
                case "state":
                    {
                        long? number = null;
                        if (value is MultiValue.Long l) number = l.Value;
                        else if (!missing) return null;

                        var text = point.StringValue;
                        if (Encoding.UTF8.GetByteCount(text ?? "") > CogniteUtils.TimeSeriesStringBytesMax)
                        {
                            if (!clean) return null;
                            // The string is optional, and CDF takes over the state from the number.
                            text = null;
                        }
                        // Unconditional, like in the data point sanitation, since the number must fit the wire format.
                        if (number.HasValue && (number < CogniteUtils.StateSetMin || number > CogniteUtils.StateSetMax)) return null;
                        if (!bad && !number.HasValue && text == null) return null;
                        return text == point.StringValue ? point : With(point, value, text);
                    }
                default:
                    return point;
            }
        }

        private static CdfWriterDatapoint With(CdfWriterDatapoint point, MultiValue? value, string? stringValue)
        {
            return new CdfWriterDatapoint
            {
                Timestamp = point.Timestamp,
                Value = value,
                StringValue = stringValue,
                Status = point.Status,
            };
        }
    }
}
