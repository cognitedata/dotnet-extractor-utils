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
        /// <param name="logger">If set, the request that failed is logged at error level: method, URL, known headers
        /// with the token redacted, body, and the response.</param>
        /// <param name="endpoint">Full URL of the setup endpoint, for the log, see <see cref="GetCdfWriterUrl"/>.</param>
        /// <returns>The config revision stored by the CDF writer</returns>
        /// <exception cref="ConfigurationException">If CDF rejects the config. Retrying with the same config will not help.</exception>
        /// <exception cref="CogniteUtilsException">If the request fails for other reasons, such as rate limiting or server errors.</exception>
        public static async Task<CdfWriterSetupResponse> SetupCdfWriter(
            this CogniteDestination destination,
            string integrationId,
            ExtractorId extractorId,
            CdfWriterConfig config,
            CancellationToken token,
            ILogger? logger = null,
            string? endpoint = null)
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
                LogFailedRequest(logger, "setup", endpoint, SerializeBody(request, indented: true), ex);
                throw new ConfigurationException($"CDF rejected the cdf-writer configuration: {ex.Code} {ex.Message}", ex);
            }
            catch (Exception ex) when (!token.IsCancellationRequested)
            {
                LogFailedRequest(logger, "setup", endpoint, SerializeBody(request, indented: true), ex);
                throw new CogniteUtilsException($"Failed to send cdf-writer configuration to CDF: {ex.Message}", ex);
            }
        }

        /// <summary>
        /// The URL of a CDF writer endpoint, <c>{base-url}/api/v1/projects/{project}/cdfwriter/{operation}</c>.
        /// </summary>
        /// <param name="baseUrl">CDF base URL</param>
        /// <param name="project">CDF project</param>
        /// <param name="operation"><c>setup</c> or <c>payload</c></param>
        public static string GetCdfWriterUrl(string baseUrl, string? project, string operation)
        {
            return $"{baseUrl.TrimEnd('/')}/api/v1/projects/{project}/cdfwriter/{operation}";
        }

        private static string SerializeBody(object request, bool indented)
        {
            try
            {
                var options = new JsonSerializerOptions(Oryx.Cognite.Common.jsonOptions) { WriteIndented = indented };
                return JsonSerializer.Serialize(request, options);
            }
            catch (Exception e)
            {
                return $"<could not serialize the request: {e.Message}>";
            }
        }

        /// <summary>
        /// Log a failed CDF writer request at error level, so that it can be reproduced. The headers are the ones that
        /// are always set, the SDK adds others, and the token is never logged.
        /// </summary>
        private static void LogFailedRequest(ILogger? logger, string operation, string? endpoint, string body, Exception ex)
        {
            if (logger == null) return;
            string response = ex.Message;
            if (ex is ResponseException rex)
            {
                var extra = rex.Extra.ValueKind == JsonValueKind.Undefined ? "" : rex.Extra.ToString();
                response = $"{rex.Code} {rex.Message}, request id {rex.RequestId ?? "unknown"}, {extra}";
            }
            logger.LogError(
                "cdf-writer {Operation} request failed.\nRequest: POST {Url}\nHeaders: Content-Type: application/json, cdf-version: alpha, Authorization: Bearer <redacted>\nBody: {Body}\nResponse: {Response}",
                operation,
                endpoint ?? $"<base-url>/api/v1/projects/<project>/cdfwriter/{operation}",
                body,
                response);
        }

        /// <summary>
        /// Send items to the CDF writer payload endpoint, grouped by task, emitted resource and operation. The request
        /// is made through the SDK's CDF writer resource.
        /// </summary>
        /// <remarks>
        /// A 422 response means an item failed validation and nothing was forwarded, and is thrown as a
        /// <see cref="ResponseException"/> like any other failing status. A 207 response is returned normally, so
        /// callers must check the result of each operation, see <see cref="GetFailures"/>.
        /// </remarks>
        /// <param name="destination">Destination to send through</param>
        /// <param name="integrationId">External ID of the integration</param>
        /// <param name="version">The config revision returned by setup, see <c>BaseExtractor.CdfWriterRevision</c>.
        /// Sent with every request.</param>
        /// <param name="data">Items to send, one entry per task. Task IDs must be unique within the request.</param>
        /// <param name="token">Cancellation token</param>
        /// <param name="logger">If set, a failed request is logged at error level: method, URL, known headers with the
        /// token redacted, a summary of the body (task ids and item counts, not the items), and the response.</param>
        /// <param name="endpoint">Full URL of the payload endpoint, for the log, see <see cref="GetCdfWriterUrl"/>.</param>
        /// <returns>The result of each CDF call made by the CDF writer</returns>
        /// <exception cref="ResponseException">If the request is rejected or fails.</exception>
        public static async Task<CdfWriterPayloadResponse> PushCdfWriterPayload(
            this CogniteDestination destination,
            string integrationId,
            int version,
            IEnumerable<CdfWriterTaskData> data,
            CancellationToken token,
            ILogger? logger = null,
            string? endpoint = null)
        {
            if (destination == null) throw new ArgumentNullException(nameof(destination));
            if (data == null) throw new ArgumentNullException(nameof(data));
            if (string.IsNullOrWhiteSpace(integrationId)) throw new ArgumentException("Integration id is required", nameof(integrationId));

            var tasks = data.ToList();
            ValidatePayload(tasks);

            var request = new CdfWriterPayloadRequest
            {
                IntegrationId = integrationId,
                Version = version,
                Data = tasks,
            };
            try
            {
                return await destination.CogniteClient.Alpha.CdfWriter.PayloadAsync(request, token).ConfigureAwait(false);
            }
            catch (Exception ex) when (!token.IsCancellationRequested)
            {
                // The items can be large, so only say what was sent.
                LogFailedRequest(logger, "payload", endpoint, SummarizePayload(integrationId, version, tasks), ex);
                throw;
            }
        }

        private static string SummarizePayload(string integrationId, int version, List<CdfWriterTaskData> tasks)
        {
            var summary = tasks.Select(t => new
            {
                taskId = t.TaskId,
                resources = t.Resources!.ToDictionary(
                    r => r.Key,
                    r => new
                    {
                        upsert = r.Value.Upsert?.Count(),
                        datapoints = r.Value.Datapoints?.Count(),
                        delete = r.Value.Delete?.Count(),
                    }),
            });
            return SerializeBody(new { integrationId, version, data = summary }, indented: false);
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
