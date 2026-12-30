using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Cognite.Extensions;
using Cognite.Extractor.Common;
using Cognite.Extractor.Utils.Unstable.Configuration;
using CogniteSdk;
using CogniteSdk.Alpha;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Cognite.Extractor.Utils.Unstable
{
    /// <summary>
    /// Extensions for configuring the CDF writer from extractor config.
    /// </summary>
    public static class CdfWriterExtensions
    {
        /// <summary>
        /// Register the extractor's identity and the <c>cdf-writer</c> config with the CDF writer,
        /// replacing the live CDF writer config for the integration. Config should be validated with
        /// <see cref="CdfWriterConfig.Validate"/> before calling this.
        /// </summary>
        /// <param name="destination">Destination to send through</param>
        /// <param name="integrationId">External ID of the integration</param>
        /// <param name="extractorId">Extractor type and version</param>
        /// <param name="config">The <c>cdf-writer</c> config</param>
        /// <param name="token">Cancellation token</param>
        /// <returns>The config revision stored by the CDF writer</returns>
        /// <exception cref="ConfigurationException">If CDF rejects the config. Retrying with the same config will not help.</exception>
        /// <exception cref="CogniteUtilsException">If the request fails for other reasons, such as rate limiting or server errors.</exception>
        public static async Task<CdfWriterSetupResponse> SetupCdfWriter(
            this CogniteDestination destination,
            string integrationId,
            ExtractorId extractorId,
            CdfWriterConfig config,
            CancellationToken token)
        {
            if (destination == null) throw new ArgumentNullException(nameof(destination));
            if (extractorId == null) throw new ArgumentNullException(nameof(extractorId));
            if (config == null) throw new ArgumentNullException(nameof(config));
            if (string.IsNullOrWhiteSpace(integrationId)) throw new ArgumentException("Integration id is required", nameof(integrationId));
            if (string.IsNullOrWhiteSpace(extractorId.ExternalId)) throw new ArgumentException("Extractor type is required", nameof(extractorId));
            if (string.IsNullOrWhiteSpace(extractorId.Version)) throw new ArgumentException("Extractor version is required", nameof(extractorId));

            var request = BuildSetupRequest(config, integrationId, extractorId);
            try
            {
                return await destination.CogniteClient.Alpha.CdfWriter.SetupAsync(request, token).ConfigureAwait(false);
            }
            catch (ResponseException ex) when (IsPermanentFailure(ex.Code))
            {
                throw new ConfigurationException($"CDF rejected the cdf-writer configuration: {ex.Code} {ex.Message}", ex);
            }
            catch (Exception ex) when (!token.IsCancellationRequested)
            {
                throw new CogniteUtilsException($"Failed to send cdf-writer configuration to CDF: {ex.Message}", ex);
            }
        }

        /// <summary>
        /// Send items to the CDF writer payload endpoint, grouped by task, emitted resource and operation. The request
        /// is made through the SDK's CDF writer resource.
        /// </summary>
        /// <remarks>
        /// A 422 response means an item failed validation and nothing was forwarded, and is thrown as a
        /// <see cref="ResponseException"/> like any other failing status. A 207 response is returned normally, so
        /// callers must check the result of each operation, see <see cref="GetFailures"/>.
        ///
        /// The HTTP client retries failing requests, but a 207 is a successful response to it. Operations that the
        /// CDF writer reports as failed with a retryable status, see <see cref="IsRetryableStatus"/>, are therefore
        /// retried here with <see cref="RetryUtil"/>, by sending the whole request again with the backoff of <paramref name="retries"/>. Upserts,
        /// data points and deletes are idempotent, so this is safe. If the failures outlast the retries the last
        /// response is returned, with the failures in it.
        /// </remarks>
        /// <param name="destination">Destination to send through</param>
        /// <param name="integrationId">External ID of the integration</param>
        /// <param name="version">The config revision returned by setup, see <c>BaseExtractor.CdfWriterRevision</c>.
        /// Sent with every request.</param>
        /// <param name="data">Items to send, one entry per task. Task IDs must be unique within the request.</param>
        /// <param name="token">Cancellation token</param>
        /// <param name="retries">Retry settings for failed operations. <c>MaxTries</c> is the number of attempts, 1 does
        /// not retry. Defaults to 5 attempts, with jitter and delays of at most 5 seconds.</param>
        /// <param name="logger">Logger to report retries and removed items to</param>
        /// <param name="sanitation">How to handle items CDF would reject. <c>Clean</c> (default) repairs data points,
        /// for example by clamping values to the range of CDF, and removes what can not be repaired. <c>Remove</c>
        /// removes it all, and <c>None</c> sends the payload as it is. External ids over the CDF limit are
        /// removed unless this is <c>None</c>, they are never truncated. Time series properties in upserts are not
        /// checked, since their shape is decided by the mapping.</param>
        /// <param name="nanReplacement">Replacement for NaN in numeric data points, which are otherwise removed.</param>
        /// <returns>The result of each CDF call made by the CDF writer, and the items that were not sent, either
        /// removed by the sanitation or rejected by the CDF writer, see <see cref="CdfWriterPushResponse.Rejected"/>. When validation of
        /// the payload fails with a 422 that lists the invalid items, those are removed and the rest is sent again,
        /// so one bad item does not fail the others.</returns>
        /// <exception cref="ResponseException">If the request is rejected or fails in a way that is not about
        /// listed items.</exception>
        public static async Task<CdfWriterPushResponse> PushCdfWriterPayload(
            this CogniteDestination destination,
            string integrationId,
            int version,
            IEnumerable<CdfWriterTaskData> data,
            CancellationToken token,
            RetryUtilConfig? retries = null,
            ILogger? logger = null,
            SanitationMode sanitation = SanitationMode.Clean,
            double? nanReplacement = null)
        {
            if (destination == null) throw new ArgumentNullException(nameof(destination));
            if (data == null) throw new ArgumentNullException(nameof(data));
            if (string.IsNullOrWhiteSpace(integrationId)) throw new ArgumentException("Integration id is required", nameof(integrationId));

            var tasks = data.ToList();
            ValidatePayload(tasks);

            logger ??= NullLogger.Instance;
            var rejected = new List<CdfWriterRejectedItem>();
            tasks = CdfWriterSanitation.Sanitize(tasks, sanitation, nanReplacement, logger, rejected, out var map);
            retries ??= new RetryUtilConfig { UseJitter = true, MaxDelay = "5s" };

            // Validation lists every invalid item and forwards nothing, so one round removes them all. The limit only
            // protects against a CDF writer that keeps finding new ones.
            for (int round = 0; tasks.Count > 0; round++)
            {
                var request = new CdfWriterPayloadRequest
                {
                    IntegrationId = integrationId,
                    Version = version,
                    Data = tasks,
                };

                try
                {
                    // Exceptions are not retried here, the HTTP client already retries those. Once the attempts run out,
                    // the last response is returned, so the caller sees the failures.
                    var response = await RetryUtil.RetryUntilAsync(
                        "cdf-writer payload",
                        () => destination.CogniteClient.Alpha.CdfWriter.PayloadAsync(request, token),
                        retries,
                        _ => false,
                        r =>
                        {
                            var retryable = r.GetFailures().FirstOrDefault(f => f.Result != null && IsRetryableStatus(f.Result.Status));
                            if (retryable != null)
                            {
                                logger.LogWarning("CDF writer operation {Task}/{Resource}/{Operation} failed with status {Status}",
                                    retryable.TaskId, retryable.Resource, retryable.Operation, retryable.Result.Status);
                            }
                            return retryable == null;
                        },
                        logger,
                        token).ConfigureAwait(false);
                    CdfWriterSanitation.RemapResultIndexes(response, map);
                    return new CdfWriterPushResponse(response, rejected);
                }
                catch (ResponseException rex) when (rex.Code == 422 && round < MaxValidationRounds
                    && CdfWriterSanitation.RemoveRejected(tasks, map, rex.GetValidationErrors(), rejected, logger))
                {
                    // The invalid items are removed, send the rest.
                }
            }

            // Everything was removed, so there is nothing left to send.
            return new CdfWriterPushResponse(new CdfWriterPayloadResponse { Data = new List<CdfWriterTaskDataResult>() }, rejected);
        }

        private const int MaxValidationRounds = 3;

        /// <summary>
        /// An item that was left out of the request, either by the sanitation or because the CDF writer rejected it
        /// when it validated the payload. The rest was sent.
        /// </summary>
        public sealed class CdfWriterRejectedItem
        {
            /// <summary>Task the item belongs to.</summary>
            public string? TaskId { get; set; }
            /// <summary>Emitted resource, for example CogniteTimeseries.</summary>
            public string Resource { get; set; } = "";
            /// <summary>Operation, upsert, datapoints or delete.</summary>
            public string Operation { get; set; } = "";
            /// <summary>Position of the item among the items of the operation that the caller passed.</summary>
            public int ItemIndex { get; set; }
            /// <summary>External ID of the item.</summary>
            public string? ExternalId { get; set; }
            /// <summary>Why the item was left out.</summary>
            public string? Reason { get; set; }
        }

        /// <summary>
        /// The response of the CDF writer, with the items that were left out because the CDF writer rejected them.
        /// </summary>
        public sealed class CdfWriterPushResponse : CdfWriterPayloadResponse
        {
            /// <summary>
            /// Items that were not sent, because they failed sanitation or validation, with positions in the items passed to <see cref="PushCdfWriterPayload"/>.
            /// They were not sent. Empty if every item was accepted.
            /// </summary>
            public IReadOnlyList<CdfWriterRejectedItem> Rejected { get; }

            internal CdfWriterPushResponse(CdfWriterPayloadResponse response, IReadOnlyList<CdfWriterRejectedItem> rejected)
            {
                Data = response.Data;
                Rejected = rejected;
            }
        }

        /// <summary>
        /// Whether the status of a failed operation says that CDF was busy or unavailable, so that sending the
        /// operation again may succeed. That is 408, 429 and 5xx. Other failures, like 400 and 409, are caused by the
        /// data itself, and 401 and 403 by access, and are not fixed by retrying.
        /// </summary>
        /// <param name="status">Status of the CDF call made by the CDF writer</param>
        /// <returns>True if the operation should be retried</returns>
        public static bool IsRetryableStatus(int? status)
        {
            return status == 408 || status == 429 || status >= 500;
        }

        /// <summary>
        /// Check the request against the constraints of the payload endpoint, so that mistakes are reported with
        /// a precise message instead of failing the whole request with a 422. Task names must be the ones of the
        /// online registry, which is checked by the CDF writer.
        /// </summary>
        private static void ValidatePayload(List<CdfWriterTaskData> tasks)
        {
            if (tasks.Count == 0) throw new ArgumentException("At least one task is required", "data");

            var seen = new HashSet<string>();
            foreach (var task in tasks)
            {
                if (task == null) throw new ArgumentException("Tasks must not be null", "data");
                if (string.IsNullOrWhiteSpace(task.TaskId))
                    throw new ArgumentException("Every task must have a task id", "data");
                if (!seen.Add(task.TaskId!))
                    throw new ArgumentException($"Task id '{task.TaskId}' is used more than once, task ids must be unique within a request", "data");
                if (task.Resources == null || task.Resources.Count == 0)
                    throw new ArgumentException($"Task '{task.TaskId}' has no resources", "data");

                foreach (var resource in task.Resources)
                {
                    if (!_resourceOperations.TryGetValue(resource.Key, out var allowed))
                        throw new ArgumentException(
                            $"Resource '{resource.Key}' of task '{task.TaskId}' is not supported, expected one of {string.Join(", ", _resourceOperations.Keys)}", "data");

                    var ops = resource.Value;
                    var counts = new[] { ops?.Upsert?.Count(), ops?.Datapoints?.Count(), ops?.Delete?.Count() };
                    if (counts.All(c => c == null))
                        throw new ArgumentException($"Resource '{resource.Key}' of task '{task.TaskId}' has no operations", "data");
                    if (counts.Any(c => c == 0))
                        throw new ArgumentException(
                            $"Resource '{resource.Key}' of task '{task.TaskId}' has an empty operation, leave operations without items as null", "data");

                    var owner = $"resource '{resource.Key}' of task '{task.TaskId}'";
                    CheckOperationAllowed(allowed, "upsert", ops!.Upsert != null, owner);
                    CheckOperationAllowed(allowed, "datapoints", ops.Datapoints != null, owner);
                    CheckOperationAllowed(allowed, "delete", ops.Delete != null, owner);
                    ValidateItems(resource.Key, ops, owner);
                }
            }
        }

        // The operations each emitted resource accepts, from the payload endpoint's spaceRouting input contract.
        private static readonly Dictionary<string, string[]> _resourceOperations = new Dictionary<string, string[]>
        {
            ["CogniteTimeseries"] = new[] { "upsert", "datapoints", "delete" },
            ["CogniteSourceSystem"] = new[] { "upsert", "delete" },
            ["CogniteStateSet"] = new[] { "upsert", "delete" },
            ["CogniteAsset"] = new[] { "delete" },
            ["edges"] = new[] { "delete" },
        };

        private static readonly string[] _datapointTypes = { "numeric", "string", "state" };

        private static void CheckOperationAllowed(string[] allowed, string operation, bool present, string owner)
        {
            if (present && !allowed.Contains(operation))
                throw new ArgumentException($"The {owner} does not accept the '{operation}' operation, it accepts {string.Join(", ", allowed)}", "data");
        }

        /// <summary>
        /// Check the items of one resource against the item schemas of the payload endpoint.
        /// </summary>
        private static void ValidateItems(string resource, CdfWriterResourceOperations ops, string owner)
        {
            foreach (var item in ops.Upsert ?? Enumerable.Empty<CdfWriterUpsertItem>())
            {
                if (item == null || string.IsNullOrWhiteSpace(item.ExternalId))
                    throw new ArgumentException($"Every upsert item of the {owner} must have an external id", "data");
            }

            foreach (var item in ops.Datapoints ?? Enumerable.Empty<CdfWriterDatapointsItem>())
            {
                if (item == null || string.IsNullOrWhiteSpace(item.ExternalId))
                    throw new ArgumentException($"Every datapoints item of the {owner} must have an external id", "data");
                if (item.Type == null || !_datapointTypes.Contains(item.Type))
                    throw new ArgumentException(
                        $"Datapoints item '{item.ExternalId}' of the {owner} must have a type of {string.Join(", ", _datapointTypes)}", "data");
                if (item.Datapoints == null || !item.Datapoints.Any())
                    throw new ArgumentException($"Datapoints item '{item.ExternalId}' of the {owner} has no data points", "data");
            }

            foreach (var item in ops.Delete ?? Enumerable.Empty<CdfWriterDeleteItem>())
            {
                if (item == null || string.IsNullOrWhiteSpace(item.ExternalId))
                    throw new ArgumentException($"Every delete item of the {owner} must have an external id", "data");
                // Edge deletes must say so, every other resource deletes nodes, where the type may be omitted.
                if (resource == "edges")
                {
                    if (item.InstanceType != "edge")
                        throw new ArgumentException($"Delete item '{item.ExternalId}' of the {owner} must have instance type 'edge'", "data");
                }
                else if (item.InstanceType != null && item.InstanceType != "node")
                {
                    throw new ArgumentException($"Delete item '{item.ExternalId}' of the {owner} must have instance type 'node' or none", "data");
                }
            }
        }

        /// <summary>
        /// A single (task, resource, operation) call made by the CDF writer that did not succeed.
        /// </summary>
        public sealed class CdfWriterOperationFailure
        {
            /// <summary>Task the operation belongs to.</summary>
            public string? TaskId { get; set; }
            /// <summary>Emitted resource, for example CogniteTimeseries.</summary>
            public string Resource { get; set; } = "";
            /// <summary>Operation, upsert, datapoints or delete.</summary>
            public string Operation { get; set; } = "";
            /// <summary>The result returned by the CDF writer.</summary>
            public CdfWriterOperationResult Result { get; set; } = new CdfWriterOperationResult();
        }

        /// <summary>
        /// List the operations of a payload response whose CDF call failed, that is whose status is 400 or above.
        /// Operations without a status, where every item was skipped, are not failures.
        /// </summary>
        /// <param name="response">Response from <see cref="PushCdfWriterPayload"/></param>
        /// <returns>The failed operations, empty if everything succeeded.</returns>
        public static IEnumerable<CdfWriterOperationFailure> GetFailures(this CdfWriterPayloadResponse response)
        {
            if (response == null) throw new ArgumentNullException(nameof(response));
            foreach (var task in response.Data ?? Enumerable.Empty<CdfWriterTaskDataResult>())
            {
                foreach (var resource in task.Resources ?? new Dictionary<string, Dictionary<string, CdfWriterOperationResult>>())
                {
                    foreach (var op in resource.Value)
                    {
                        if (op.Value.Status is int status && status >= 400)
                        {
                            yield return new CdfWriterOperationFailure
                            {
                                TaskId = task.TaskId,
                                Resource = resource.Key,
                                Operation = op.Key,
                                Result = op.Value,
                            };
                        }
                    }
                }
            }
        }

        /// <summary>
        /// One item that the CDF writer rejected when it validated a payload, from the <c>errors</c> of a 422 response.
        /// </summary>
        public sealed class CdfWriterValidationError
        {
            /// <summary>Position of the task in the request's data, if reported.</summary>
            public int? DataIndex { get; set; }
            /// <summary>Task the item belongs to.</summary>
            public string? TaskId { get; set; }
            /// <summary>Emitted resource, for example CogniteTimeseries.</summary>
            public string? Resource { get; set; }
            /// <summary>Operation, upsert, datapoints or delete.</summary>
            public string? Operation { get; set; }
            /// <summary>
            /// Position of the item in the operation's items, as sent. If <see cref="PushCdfWriterPayload"/> removed
            /// items while sanitizing, this is the position after that.
            /// </summary>
            public int? ItemIndex { get; set; }
            /// <summary>Why the item was rejected.</summary>
            public string? Reason { get; set; }
        }

        /// <summary>
        /// The items that the CDF writer rejected when it validated a payload. Validation happens before anything is
        /// forwarded to CDF, so when it fails with a 422 nothing was written, and this lists every invalid item. Entries
        /// are read leniently, a member that is missing is null.
        /// </summary>
        /// <param name="exception">Exception thrown by <see cref="PushCdfWriterPayload"/></param>
        /// <returns>The rejected items, empty if the response did not list any, for example because it is not a
        /// validation failure.</returns>
        public static IReadOnlyList<CdfWriterValidationError> GetValidationErrors(this ResponseException exception)
        {
            if (exception == null) throw new ArgumentNullException(nameof(exception));
            var result = new List<CdfWriterValidationError>();
            if (exception.AdditionalData == null
                || !exception.AdditionalData.TryGetValue("errors", out var errors)
                || errors.ValueKind != JsonValueKind.Array)
            {
                return result;
            }

            foreach (var error in errors.EnumerateArray())
            {
                if (error.ValueKind != JsonValueKind.Object) continue;
                result.Add(new CdfWriterValidationError
                {
                    DataIndex = GetInt(error, "dataIndex"),
                    TaskId = GetString(error, "taskId"),
                    Resource = GetString(error, "resource"),
                    Operation = GetString(error, "operation"),
                    ItemIndex = GetInt(error, "itemIndex"),
                    Reason = GetString(error, "reason"),
                });
            }
            return result;
        }

        private static int? GetInt(JsonElement element, string name)
        {
            return element.TryGetProperty(name, out var value) && value.ValueKind == JsonValueKind.Number && value.TryGetInt32(out var i)
                ? i : (int?)null;
        }

        private static string? GetString(JsonElement element, string name)
        {
            return element.TryGetProperty(name, out var value) && value.ValueKind == JsonValueKind.String ? value.GetString() : null;
        }

        /// <summary>
        /// Build the request sent to the CDF writer setup endpoint. Mappings and bindings are sent as configured.
        /// </summary>
        /// <param name="config">The <c>cdf-writer</c> config</param>
        /// <param name="integrationId">External ID of the integration</param>
        /// <param name="extractorId">Extractor type and version</param>
        /// <returns>Request</returns>
        public static CdfWriterSetupRequest BuildSetupRequest(
            CdfWriterConfig config,
            string integrationId,
            ExtractorId extractorId)
        {
            if (config == null) throw new ArgumentNullException(nameof(config));
            if (extractorId == null) throw new ArgumentNullException(nameof(extractorId));

            return new CdfWriterSetupRequest()
            {
                IntegrationId = integrationId,
                ExtractorType = extractorId.ExternalId,
                ExtractorVersion = extractorId.Version,
                Merge = config.Merge,
                Mappings = (config.Mappings ?? Enumerable.Empty<CdfWriterMappingConfig>()).Select(ToMapping).ToList(),
                Bindings = (config.Bindings ?? Enumerable.Empty<CdfWriterBindingConfig>()).Select(ToBinding).ToList(),
            };
        }

        /// <summary>
        /// A binding is sent for either its task group or its single task.
        /// </summary>
        private static CdfWriterBinding ToBinding(CdfWriterBindingConfig binding)
        {
            return new CdfWriterBinding
            {
                TaskGroupId = binding.TaskGroupId,
                TaskId = binding.TaskId,
                MappingId = binding.MappingId,
            };
        }

        private static CdfWriterMapping ToMapping(CdfWriterMappingConfig mapping)
        {
            var resources = mapping.Resources?.ToDictionary(kvp => kvp.Key, kvp => new CdfWriterMappingResource
            {
                Parameters = kvp.Value.Parameters == null ? null : new CdfWriterSpaceRoutingParameters
                {
                    Property = kvp.Value.Parameters.Property?.ToList(),
                    Rules = kvp.Value.Parameters.Rules?.Select(r => new CdfWriterSpaceRoutingRule
                    {
                        Pattern = r.Pattern,
                        Space = r.Space,
                    }).ToList(),
                    Default = kvp.Value.Parameters.Default,
                },
                Properties = kvp.Value.Properties,
                AutoCreateDirectRelations = kvp.Value.AutoCreateDirectRelations,
            });

            return new CdfWriterMapping(resources)
            {
                ExternalId = mapping.ExternalId,
                Name = mapping.Name,
                Description = mapping.Description,
                Kind = mapping.Kind,
                ApiVersion = mapping.ApiVersion,
            };
        }

        /// <summary>
        /// Whether a status code indicates that CDF rejected the config itself, as opposed to
        /// authentication, authorization, availability, or transient server and rate limiting errors.
        /// </summary>
        private static bool IsPermanentFailure(int status)
        {
            // Only statuses meaning "the payload is invalid". 401, 403 and 404 are credential, ACL or
            // availability problems that are not fixed by changing the cdf-writer config.
            return status == 400 || status == 422;
        }
    }
}
