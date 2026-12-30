using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using Cognite.Extensions;
using CogniteSdk;
using CogniteSdk.Alpha;
using Microsoft.Extensions.Logging;
using static Cognite.Extractor.Utils.Unstable.CdfWriterExtensions;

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
            // `UTF8.get_byte_count` is a slightly expensive operation, and since one UTF character can be at most three bytes,
            // we use the first overly strict check to optimize performance, and the second check is the real constraint.
            return externalId.Length <= Sanitation.ExternalIdMax / 3 ||
                (externalId.Length <= Sanitation.ExternalIdMax && Encoding.UTF8.GetByteCount(externalId) <= Sanitation.ExternalIdMaxBytes);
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
        /// <returns>Copies of the tasks that can be sent. Items, resources and tasks that end up empty are left out,
        /// so this is empty if nothing is left. The copies can be changed without changing the input.</returns>
        /// <param name="rejected">Items removed by the sanitation are added to this, with their positions in the input
        /// and the reason, so that the caller can see data that was not sent.</param>
        /// <param name="map">Where each sent item came from, so that positions the CDF writer reports can be
        /// translated back to the input.</param>
        public static List<CdfWriterTaskData> Sanitize(
            List<CdfWriterTaskData> tasks,
            SanitationMode mode,
            double? nanReplacement,
            ILogger logger,
            List<CdfWriterRejectedItem> rejected,
            out IndexMap map)
        {
            if (mode == SanitationMode.None)
            {
                map = IndexMap.Identity(tasks);
                return tasks.Select(Copy).ToList();
            }
            var clean = mode == SanitationMode.Clean;
            var stats = new Stats(rejected);
            var indexes = new IndexMap();

            var result = new List<CdfWriterTaskData>();
            foreach (var task in tasks)
            {
                var sanitized = new CdfWriterTaskData { TaskId = task.TaskId };
                foreach (var resource in task.Resources!)
                {
                    var ops = resource.Value;
                    var upsert = FilterIds(ops.Upsert, i => i.ExternalId, stats, (task.TaskId!, resource.Key, "upsert"), out var upsertFrom);
                    var delete = FilterIds(ops.Delete, i => i.ExternalId, stats, (task.TaskId!, resource.Key, "delete"), out var deleteFrom);
                    var datapoints = SanitizeDatapoints(ops.Datapoints, clean, nanReplacement, stats, (task.TaskId!, resource.Key, "datapoints"), out var datapointsFrom);
                    if (upsert == null && delete == null && datapoints == null) continue;
                    sanitized.AddResource(resource.Key, new CdfWriterResourceOperations
                    {
                        Upsert = upsert,
                        Delete = delete,
                        Datapoints = datapoints,
                    });
                    indexes.AddItems(task.TaskId!, resource.Key, "upsert", upsertFrom);
                    indexes.AddItems(task.TaskId!, resource.Key, "delete", deleteFrom);
                    indexes.AddItems(task.TaskId!, resource.Key, "datapoints", datapointsFrom);
                }
                if (sanitized.Resources != null && sanitized.Resources.Count > 0) result.Add(sanitized);
            }

            stats.Log(logger);
            map = indexes;
            return result;
        }

        private static CdfWriterTaskData Copy(CdfWriterTaskData task)
        {
            var copy = new CdfWriterTaskData { TaskId = task.TaskId };
            foreach (var resource in task.Resources!)
            {
                var ops = resource.Value;
                copy.AddResource(resource.Key, new CdfWriterResourceOperations
                {
                    Upsert = ops.Upsert?.ToList(),
                    Datapoints = ops.Datapoints?.ToList(),
                    Delete = ops.Delete?.ToList(),
                });
            }
            return copy;
        }

        private static readonly string[] _operations = { "upsert", "datapoints", "delete" };

        private static List<object>? ItemsOf(CdfWriterResourceOperations ops, string operation)
        {
            switch (operation)
            {
                case "upsert": return ops.Upsert?.Cast<object>().ToList();
                case "datapoints": return ops.Datapoints?.Cast<object>().ToList();
                case "delete": return ops.Delete?.Cast<object>().ToList();
                default: return null;
            }
        }

        private static string? ExternalIdOf(object item)
        {
            switch (item)
            {
                case CdfWriterUpsertItem u: return u.ExternalId;
                case CdfWriterDatapointsItem d: return d.ExternalId;
                case CdfWriterDeleteItem x: return x.ExternalId;
                default: return null;
            }
        }

        /// <summary>
        /// Remove the items that the CDF writer listed as invalid from the tasks, which are copies that are not the
        /// caller's. Nothing is changed if the errors can not all be matched to an item of the request, since removing
        /// the wrong items would be worse than failing.
        /// </summary>
        /// <param name="tasks">The tasks that were sent</param>
        /// <param name="map">Where the sent items came from</param>
        /// <param name="errors">Errors of the CDF writer, with positions in the items that were sent</param>
        /// <param name="rejected">The removed items are added to this, with their positions in the input</param>
        /// <param name="logger">Logger to report removed items to</param>
        /// <returns>True if items were removed</returns>
        public static bool RemoveRejected(
            List<CdfWriterTaskData> tasks,
            IndexMap map,
            IReadOnlyList<CdfWriterValidationError> errors,
            List<CdfWriterRejectedItem> rejected,
            ILogger logger)
        {
            if (errors.Count == 0) return false;
            var byId = new Dictionary<string, CdfWriterTaskData>();
            foreach (var t in tasks) byId[t.TaskId!] = t;
            // Items are materialised once per operation, copying them for every error is quadratic.
            var itemCache = new Dictionary<(string Task, string Resource, string Operation), List<object>?>();
            List<object>? Items(string taskId, string resource, string operation, CdfWriterResourceOperations ops)
            {
                var k = (taskId, resource, operation);
                if (!itemCache.TryGetValue(k, out var list)) itemCache[k] = list = ItemsOf(ops, operation);
                return list;
            }

            var removals = new Dictionary<(string Task, string Resource, string Operation), Dictionary<int, string>>();
            foreach (var error in errors)
            {
                if (error.TaskId == null || !byId.TryGetValue(error.TaskId, out var task)) return false;
                if (task.Resources == null || error.Resource == null || error.Operation == null || error.ItemIndex == null) return false;
                if (!task.Resources.TryGetValue(error.Resource, out var ops)) return false;
                var items = Items(error.TaskId, error.Resource, error.Operation, ops);
                if (items == null || error.ItemIndex < 0 || error.ItemIndex >= items.Count) return false;

                var key = (error.TaskId, error.Resource, error.Operation);
                if (!removals.TryGetValue(key, out var indexes)) removals[key] = indexes = new Dictionary<int, string>();
                var index = error.ItemIndex.Value;
                indexes[index] = indexes.TryGetValue(index, out var existing) ? $"{existing}; {error.Reason}" : error.Reason ?? "";
            }

            // Data points of a series whose upsert was rejected are removed too, since the series is not created
            // and CDF would fail the data points for it.
            foreach (var removal in removals.Where(r => r.Key.Operation == "upsert").ToList())
            {
                var (taskId, resource, _) = removal.Key;
                var ops = byId[taskId].Resources![resource];
                var upserts = Items(taskId, resource, "upsert", ops)!;
                var points = Items(taskId, resource, "datapoints", ops);
                if (points == null) continue;
                var ids = new HashSet<string>(removal.Value.Keys.Select(i => ExternalIdOf(upserts[i])).OfType<string>());
                if (ids.Count == 0) continue;
                var pointKey = (taskId, resource, "datapoints");
                if (!removals.TryGetValue(pointKey, out var pointIndexes)) removals[pointKey] = pointIndexes = new Dictionary<int, string>();
                for (int i = 0; i < points.Count; i++)
                {
                    var id = ExternalIdOf(points[i]);
                    if (id != null && ids.Contains(id) && !pointIndexes.ContainsKey(i))
                        pointIndexes[i] = "The upsert of the same external id was rejected, so the data points were not sent";
                }
            }

            var added = new List<CdfWriterRejectedItem>();
            foreach (var removal in removals)
            {
                var (taskId, resource, operation) = removal.Key;
                var ops = byId[taskId].Resources![resource];
                var items = Items(taskId, resource, operation, ops)!;
                foreach (var entry in removal.Value.OrderBy(e => e.Key))
                {
                    added.Add(new CdfWriterRejectedItem
                    {
                        TaskId = taskId,
                        Resource = resource,
                        Operation = operation,
                        ItemIndex = map.Original(taskId, resource, operation, entry.Key) ?? -1,
                        ExternalId = ExternalIdOf(items[entry.Key]),
                        Reason = entry.Value,
                    });
                }
                var kept = items.Where((_, i) => !removal.Value.ContainsKey(i)).ToList();
                map.Remove(taskId, resource, operation, removal.Value.Keys);
                switch (operation)
                {
                    case "upsert": ops.Upsert = kept.Count > 0 ? kept.Cast<CdfWriterUpsertItem>().ToList() : null; break;
                    case "datapoints": ops.Datapoints = kept.Count > 0 ? kept.Cast<CdfWriterDatapointsItem>().ToList() : null; break;
                    case "delete": ops.Delete = kept.Count > 0 ? kept.Cast<CdfWriterDeleteItem>().ToList() : null; break;
                }
            }

            // Resources and tasks without items are not valid to send, so they are left out.
            foreach (var task in tasks.ToList())
            {
                foreach (var resource in task.Resources!.Where(r => r.Value.Upsert == null && r.Value.Datapoints == null && r.Value.Delete == null).ToList())
                {
                    task.Resources!.Remove(resource.Key);
                }
                if (task.Resources!.Count == 0) tasks.Remove(task);
            }

            rejected.AddRange(added);
            var first = added[0];
            logger.LogWarning(
                "The CDF writer rejected {Count} items when validating the payload, they are skipped and the rest is sent. " +
                "For example item {Index} '{Id}' of {Task}/{Resource}/{Operation}: {Reason}",
                added.Count, first.ItemIndex, first.ExternalId, first.TaskId, first.Resource, first.Operation, first.Reason);
            return true;
        }

        /// <summary>
        /// Translate the item positions that Charon reports in operation results, which count the items that were
        /// sent, to the positions in the items the caller passed.
        /// </summary>
        public static void RemapResultIndexes(CdfWriterPayloadResponse response, IndexMap map)
        {
            foreach (var task in response.Data ?? Enumerable.Empty<CdfWriterTaskDataResult>())
            {
                if (task.TaskId == null || task.Resources == null) continue;
                foreach (var resource in task.Resources)
                {
                    foreach (var op in resource.Value)
                    {
                        var result = op.Value;
                        if (result == null) continue;
                        int Remap(int sent) => map.Original(task.TaskId, resource.Key, op.Key, sent) ?? -1;
                        if (result.TypeMismatches != null)
                        {
                            var list = result.TypeMismatches.ToList();
                            foreach (var m in list) m.ItemIndex = Remap(m.ItemIndex);
                            result.TypeMismatches = list;
                        }
                        if (result.PlacementConflicts != null)
                        {
                            var list = result.PlacementConflicts.ToList();
                            foreach (var c in list) c.ItemIndex = Remap(c.ItemIndex);
                            result.PlacementConflicts = list;
                        }
                    }
                }
            }
        }

        /// <summary>
        /// The position in the input of each item that was sent, for translating the positions in the errors of the
        /// CDF writer, which count the items it received, back to the items the caller passed.
        /// </summary>
        internal sealed class IndexMap
        {
            private readonly Dictionary<string, List<int>> _items = new Dictionary<string, List<int>>();

            private static string Key(string task, string resource, string operation) => $"{task}\n{resource}\n{operation}";

            /// <summary>A map for tasks where every item is sent, at the position it has in the input.</summary>
            public static IndexMap Identity(IEnumerable<CdfWriterTaskData> tasks)
            {
                var map = new IndexMap();
                foreach (var task in tasks)
                {
                    foreach (var resource in task.Resources!)
                    {
                        foreach (var operation in _operations)
                        {
                            var count = ItemsOf(resource.Value, operation)?.Count;
                            if (count > 0) map.AddItems(task.TaskId!, resource.Key, operation, Enumerable.Range(0, count.Value).ToList());
                        }
                    }
                }
                return map;
            }

            public void AddItems(string task, string resource, string operation, List<int>? originalIndexes)
            {
                if (originalIndexes != null) _items[Key(task, resource, operation)] = originalIndexes;
            }

            /// <summary>The position in the input of an item that was sent, if it is known.</summary>
            public int? Original(string task, string resource, string operation, int sentIndex)
            {
                return _items.TryGetValue(Key(task, resource, operation), out var from) && sentIndex >= 0 && sentIndex < from.Count
                    ? from[sentIndex] : (int?)null;
            }

            /// <summary>Forget the sent items at these positions, which are removed from the request.</summary>
            public void Remove(string task, string resource, string operation, IEnumerable<int> sentIndexes)
            {
                var key = Key(task, resource, operation);
                if (!_items.TryGetValue(key, out var from)) return;
                var removed = new HashSet<int>(sentIndexes);
                _items[key] = from.Where((_, i) => !removed.Contains(i)).ToList();
            }
        }

        private sealed class Stats
        {
            private readonly List<CdfWriterRejectedItem> _removed;

            public Stats(List<CdfWriterRejectedItem> removed)
            {
                _removed = removed;
            }

            public void Remove((string Task, string Resource, string Operation) at, int index, string? externalId, string reason)
            {
                _removed.Add(new CdfWriterRejectedItem
                {
                    TaskId = at.Task,
                    Resource = at.Resource,
                    Operation = at.Operation,
                    ItemIndex = index,
                    ExternalId = externalId,
                    Reason = reason,
                });
            }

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

        // from gets the position in the input of every item that is kept.
        private static List<T>? FilterIds<T>(
            IEnumerable<T>? items,
            Func<T, string?> id,
            Stats stats,
            (string Task, string Resource, string Operation) at,
            out List<int>? from)
        {
            from = null;
            if (items == null) return null;
            var result = new List<T>();
            from = new List<int>();
            int position = 0;
            foreach (var item in items)
            {
                var externalId = id(item);
                if (IsValidExternalId(externalId))
                {
                    result.Add(item);
                    from.Add(position);
                }
                else
                {
                    stats.BadIds++;
                    stats.FirstBadId ??= externalId;
                    stats.Remove(at, position, externalId,
                        $"External id is longer than {Sanitation.ExternalIdMax} characters or {Sanitation.ExternalIdMaxBytes} bytes");
                }
                position++;
            }
            return result.Count > 0 ? result : null;
        }

        private static List<CdfWriterDatapointsItem>? SanitizeDatapoints(
            IEnumerable<CdfWriterDatapointsItem>? items,
            bool clean,
            double? nanReplacement,
            Stats stats,
            (string Task, string Resource, string Operation) at,
            out List<int>? from)
        {
            from = null;
            if (items == null) return null;
            var result = new List<CdfWriterDatapointsItem>();
            from = new List<int>();
            var valid = FilterIds(items, i => i.ExternalId, stats, at, out var validFrom) ?? new List<CdfWriterDatapointsItem>();
            for (int n = 0; n < valid.Count; n++)
            {
                var item = valid[n];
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
                    points.Add((CdfWriterDatapoint)cleaned);
                }
                if (points.Count == 0)
                {
                    stats.Remove(at, validFrom![n], item.ExternalId, "None of the data points could be sent to CDF");
                    continue;
                }
                result.Add(new CdfWriterDatapointsItem { ExternalId = item.ExternalId, Type = item.Type, Datapoints = points });
                from.Add(validFrom![n]);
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
            if (point == null || point.Timestamp < CogniteUtils.TimestampMin || point.Timestamp > CogniteUtils.TimestampMax) return null;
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
                        else if (value is MultiValue.Double dbl && dbl.Value == Math.Floor(dbl.Value)
                            && dbl.Value >= CogniteUtils.StateSetMin && dbl.Value <= CogniteUtils.StateSetMax)
                        {
                            // A whole number is a valid state, like the data point sanitation accepts it.
                            number = (long)dbl.Value;
                        }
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
                        return text == point.StringValue && !(value is MultiValue.Double)
                            ? point
                            : With(point, number.HasValue ? MultiValue.Create(number.Value) : value, text);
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
