#nullable enable
using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Cognite.Extensions;
using Cognite.Extensions.Unstable;
using Cognite.Extractor.Common;
using Cognite.Extractor.Configuration;
using Cognite.Extractor.Testing;
using Cognite.Extractor.Utils;
using Cognite.Extractor.Utils.Unstable;
using Cognite.Extractor.Utils.Unstable.Configuration;
using CogniteSdk;
using CogniteSdk.Alpha;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Xunit;
using Xunit.Abstractions;

namespace ExtractorUtils.Test.Unit.Unstable
{
    public class CdfWriterTests
    {
        private readonly ITestOutputHelper _output;

        public CdfWriterTests(ITestOutputHelper output)
        {
            _output = output;
        }

        private class RootConfig
        {
            public CdfWriterConfig? CdfWriter { get; set; }
        }

        private const string Yaml = @"
cdf-writer:
  merge: preserve
  mappings:
    - external-id: fba8cb22-e44a-4ee1-9282-57ce84f23d7c
      name: Norway time series
      kind: spaceRouting
      description: Route Norwegian sites to their own spaces
      resources:
        CogniteTimeseries:
          parameters:
            property: [externalId]
            rules:
              - pattern: ""nor-oslo-.*""
                space: sp-oslo
              - pattern: ""nor-.*""
                space: sp-norway
            default: sp-other
          properties: |
            { ""properties"": input.properties }
          auto-create-direct-relations: false
        CogniteSourceSystem:
          parameters:
            default: sp-norway
    - external-id: 7e3b9a52-1c4d-4f8a-9b6e-0d2c5f8a1e93
      name: Norway time series (state series)
      kind: spaceRouting
      api-version: beta
      resources:
        CogniteTimeseries:
          parameters:
            property: [extractedData, site]
            rules:
              - pattern: oslo
                space: sp-oslo
            default: sp-other
        CogniteStateSet:
          parameters:
            default: sp-norway
  bindings:
    - task-group-id: timeseries-write-path
      mapping-id: fba8cb22-e44a-4ee1-9282-57ce84f23d7c
    - task-id: ""Browse OPC-UA Node Hierarchy""
      mapping-id: 7e3b9a52-1c4d-4f8a-9b6e-0d2c5f8a1e93
    - task-id: ""Stream data to CDF""
      mapping-id: 7e3b9a52-1c4d-4f8a-9b6e-0d2c5f8a1e93
";

        private static readonly ExtractorId extractorId = new ExtractorId
        {
            ExternalId = "cognite-opcua",
            Version = "1.0.0",
        };

        private static CdfWriterConfig Parse(string yaml = Yaml)
            => ConfigurationUtils.ReadString<RootConfig>(yaml).CdfWriter!;

        [Fact]
        public void TestParseConfig()
        {
            var config = Parse();
            Assert.Null(CdfWriterConfig.Validate(config));
            Assert.Equal("preserve", config.Merge);
            Assert.Equal(2, config.Mappings!.Count);
            Assert.Equal(3, config.Bindings!.Count);

            var mapping = config.Mappings[0];
            Assert.Equal("spaceRouting", mapping.Kind);
            Assert.Null(mapping.ApiVersion);
            // Resource keys are kept verbatim, not converted by the naming convention.
            Assert.Equal(new[] { "CogniteTimeseries", "CogniteSourceSystem" }, mapping.Resources!.Keys);
            var ts = mapping.Resources["CogniteTimeseries"];
            Assert.Equal(new[] { "externalId" }, ts.Parameters!.Property);
            Assert.Equal(2, ts.Parameters.Rules!.Count);
            Assert.Equal("nor-oslo-.*", ts.Parameters.Rules[0].Pattern);
            Assert.Equal("sp-oslo", ts.Parameters.Rules[0].Space);
            Assert.Equal("sp-other", ts.Parameters.Default);
            Assert.Contains("input.properties", ts.Properties, StringComparison.Ordinal);
            Assert.False(ts.AutoCreateDirectRelations);
            var source = mapping.Resources["CogniteSourceSystem"];
            Assert.Null(source.Parameters!.Property);
            Assert.Null(source.Parameters.Rules);
            Assert.Null(source.AutoCreateDirectRelations);

            Assert.Equal("beta", config.Mappings[1].ApiVersion);
            Assert.Equal(new[] { "extractedData", "site" }, config.Mappings[1].Resources!["CogniteTimeseries"].Parameters!.Property);

            Assert.Equal("timeseries-write-path", config.Bindings[0].TaskGroupId);
            Assert.Null(config.Bindings[0].TaskId);
            Assert.Null(config.Bindings[1].TaskGroupId);
            Assert.Equal("Browse OPC-UA Node Hierarchy", config.Bindings[1].TaskId);
            Assert.Null(config.Bindings[2].TaskGroupId);
            Assert.Equal("Stream data to CDF", config.Bindings[2].TaskId);

            Assert.Null(ConfigurationUtils.ReadString<RootConfig>("{}").CdfWriter);
        }

        private static CdfWriterConfig Valid() => new CdfWriterConfig
        {
            Mappings = new List<CdfWriterMappingConfig>
            {
                new CdfWriterMappingConfig
                {
                    ExternalId = "m1",
                    Name = "M1",
                    Kind = "spaceRouting",
                    Resources = new Dictionary<string, CdfWriterResourceConfig>
                    {
                        ["CogniteTimeseries"] = new CdfWriterResourceConfig
                        {
                            Parameters = new SpaceRoutingParametersConfig
                            {
                                Property = new List<string> { "externalId" },
                                Rules = new List<SpaceRoutingRuleConfig> { new SpaceRoutingRuleConfig { Pattern = "a.*", Space = "sp-a" } },
                                Default = "sp",
                            },
                        },
                    },
                },
            },
            Bindings = new List<CdfWriterBindingConfig>
            {
                new CdfWriterBindingConfig { MappingId = "m1", TaskGroupId = "group" },
            },
        };

        public static IEnumerable<object[]> InvalidConfigs()
        {
            (Action<CdfWriterConfig> change, string error)[] cases =
            {
                (c => c.Merge = "overwrite", "cdf-writer.merge must be"),
                (c => c.Mappings = null, "Missing required field cdf-writer.mappings"),
                (c => c.Bindings = new List<CdfWriterBindingConfig>(), "Missing required field cdf-writer.bindings"),
                (c => c.Mappings![0].ExternalId = null, "cdf-writer.mappings[0].external-id"),
                (c => c.Mappings![0].Name = "", "cdf-writer.mappings[0].name"),
                (c => c.Mappings![0].Kind = null, "cdf-writer.mappings[0].kind"),
                (c => c.Mappings![0].ApiVersion = "v2", "cdf-writer.mappings[0].api-version must be"),
                (c => c.Mappings![0].Resources = null, "cdf-writer.mappings[0].resources"),
                (c => c.Mappings![0].Resources!["CogniteStateSet"] = new CdfWriterResourceConfig { Parameters = new SpaceRoutingParametersConfig { Default = "sp" } },
                    "must be 'beta' when CogniteStateSet"),
                (c => c.Mappings!.Add(c.Mappings[0]), "external-id 'm1' is not unique"),
                (c => c.Mappings![0].Resources!["CogniteTimeseries"].Parameters = null, "resources.CogniteTimeseries.parameters"),
                (c => c.Mappings![0].Resources!["CogniteTimeseries"].Properties = " ", "resources.CogniteTimeseries.properties must not be empty"),
                (c => c.Mappings![0].Resources!["CogniteTimeseries"].Parameters!.Default = null, "parameters.default"),
                (c => c.Mappings![0].Resources!["CogniteTimeseries"].Parameters!.Property = null, "property is required when"),
                (c => c.Mappings![0].Resources!["CogniteTimeseries"].Parameters!.Rules = null, "rules is required when"),
                (c => c.Mappings![0].Resources!["CogniteTimeseries"].Parameters!.Property = new List<string>(), "property must not be empty"),
                (c => c.Mappings![0].Resources!["CogniteTimeseries"].Parameters!.Property = new List<string> { "extractedData.site" }, "must not contain dots"),
                (c => c.Mappings![0].Resources!["CogniteTimeseries"].Parameters!.Rules = new List<SpaceRoutingRuleConfig>(), "rules must not be empty"),
                (c => c.Mappings![0].Resources!["CogniteTimeseries"].Parameters!.Rules![0].Space = null, "rules[0].space"),
                (c => c.Mappings![0].Resources!["CogniteTimeseries"].Parameters!.Rules!.Add(new SpaceRoutingRuleConfig { Pattern = "a.*", Space = "x" }),
                    "rules[1].pattern 'a.*' is not unique"),
                (c => c.Bindings![0].MappingId = "m2", "does not reference an existing mapping"),
                (c => c.Bindings![0].TaskGroupId = null, "exactly one of task-group-id and task-id"),
                (c => c.Bindings![0].TaskId = "task", "exactly one of task-group-id and task-id"),
                (c => c.Bindings![0].TaskGroupId = " ", "bindings[0].task-group-id must not be empty"),
                (c => { c.Bindings![0].TaskGroupId = null; c.Bindings[0].TaskId = " "; }, "bindings[0].task-id must not be empty"),
                (c => c.Bindings!.Add(new CdfWriterBindingConfig { MappingId = "m1", TaskGroupId = "group" }), "binds group group for resource 'CogniteTimeseries'"),
                (c => c.Bindings!.AddRange(new[]
                {
                    new CdfWriterBindingConfig { MappingId = "m1", TaskId = "b" },
                    new CdfWriterBindingConfig { MappingId = "m1", TaskId = "b" },
                }), "binds task b for resource 'CogniteTimeseries'"),
            };
            return cases.Select(c => new object[] { c.change, c.error });
        }

        [Theory]
        [MemberData(nameof(InvalidConfigs))]
        public void TestValidateInvalid(Action<CdfWriterConfig> change, string expected)
        {
            if (change == null)
            {
                throw new ArgumentNullException(nameof(change));
            }
            var config = Valid();
            Assert.Null(CdfWriterConfig.Validate(config));
            change(config);
            var error = CdfWriterConfig.Validate(config);
            Assert.NotNull(error);
            Assert.Contains(expected, error, StringComparison.Ordinal);
        }

        [Fact]
        public void TestValidateNull()
        {
            Assert.Null(CdfWriterConfig.Validate(null));
        }

        [Fact]
        public void TestBuildSetupRequest()
        {
            var request = CdfWriterExtensions.BuildSetupRequest(Parse(), "my-integration", extractorId);

            Assert.Equal("my-integration", request.IntegrationId);
            Assert.Equal("cognite-opcua", request.ExtractorType);
            Assert.Equal("1.0.0", request.ExtractorVersion);
            Assert.Equal("preserve", request.Merge);

            var mappings = request.Mappings!.ToList();
            Assert.Equal(2, mappings.Count);
            var ts = mappings[0].Resources!["CogniteTimeseries"];
            Assert.Equal(new[] { "externalId" }, ts.Parameters!.Property);
            Assert.Equal("sp-norway", ts.Parameters.Rules!.ElementAt(1).Space);
            Assert.False(ts.AutoCreateDirectRelations);
            Assert.Equal("beta", mappings[1].ApiVersion);

            // One binding for the group, then one per task.
            var bindings = request.Bindings!.ToList();
            Assert.Equal(3, bindings.Count);
            Assert.Equal("timeseries-write-path", bindings[0].TaskGroupId);
            Assert.Null(bindings[0].TaskId);
            Assert.Equal("fba8cb22-e44a-4ee1-9282-57ce84f23d7c", bindings[0].MappingId);
            Assert.Equal("Browse OPC-UA Node Hierarchy", bindings[1].TaskId);
            Assert.Equal("Stream data to CDF", bindings[2].TaskId);
            Assert.All(bindings.Skip(1), b =>
            {
                Assert.Null(b.TaskGroupId);
                Assert.Equal("7e3b9a52-1c4d-4f8a-9b6e-0d2c5f8a1e93", b.MappingId);
            });
        }

        private sealed class SetupServer
        {
            public HttpStatusCode Status { get; set; } = HttpStatusCode.OK;
            public string? LastUrl { get; private set; }
            public string? LastBody { get; private set; }
            public int Calls { get; private set; }
            public string? Body { get; set; }
            /// <summary>Bodies to answer the next calls with, in order, before falling back to <see cref="Body"/>.</summary>
            public Queue<string> Bodies { get; } = new Queue<string>();
            /// <summary>Statuses to answer the next calls with, in order, before falling back to <see cref="Status"/>.</summary>
            public Queue<HttpStatusCode> Statuses { get; } = new Queue<HttpStatusCode>();

            public async Task<HttpResponseMessage> Send(HttpRequestMessage message, CancellationToken token)
            {
                var uri = message.RequestUri!.ToString();
                if (uri == "http://example.url/token")
                {
                    return new HttpResponseMessage
                    {
                        StatusCode = HttpStatusCode.OK,
                        Content = new StringContent("{\"token_type\":\"Bearer\",\"expires_in\":3600,\"access_token\":\"token\"}"),
                    };
                }
                Calls++;
                LastUrl = uri;
                LastBody = await message.Content!.ReadAsStringAsync(token);
                if (Bodies.Count > 0) Body = Bodies.Dequeue();
                var status = Statuses.Count > 0 ? Statuses.Dequeue() : Status;
                var responseBody = Body ?? (status == HttpStatusCode.OK
                    ? "{\"integrationId\":\"my-integration\",\"version\":3}"
                    : "{\"error\":{\"code\":" + (int)status + ",\"message\":\"test failure\"}}");
                return new HttpResponseMessage
                {
                    StatusCode = status,
                    Content = new StringContent(responseBody, System.Text.Encoding.UTF8, "application/json"),
                };
            }
        }

        private (ServiceProvider provider, CogniteDestination destination, SetupServer server) GetDestination()
        {
            var config = new ConnectionConfig
            {
                Project = "project",
                BaseUrl = "https://greenfield.cognitedata.com",
                Integration = new IntegrationConfig { ExternalId = "test-integration" },
                Authentication = new ClientCredentialsConfig
                {
                    ClientId = "someId",
                    ClientSecret = "thisIsASecret",
                    Scopes = new Cognite.Common.ListOrSpaceSeparated("https://greenfield.cognitedata.com/.default"),
                    MinTtl = "60s",
                    TokenUrl = "http://example.url/token",
                },
                CdfConnection = new CdfConnectionConfig
                {
                    Retries = new Cognite.Extractor.Utils.Unstable.Configuration.RetryConfig { MaxRetries = 0, MaxBackoff = "10ms" },
                },
            };
            var server = new SetupServer();
            var services = new ServiceCollection();
            services.AddConfig(config, typeof(ConnectionConfig));
            var mocks = TestUtilities.GetMockedHttpClientFactory(server.Send);
            services.AddSingleton(mocks.factory.Object);
            services.AddTestLogging(_output);
            DestinationUtilsUnstable.AddCogniteClient(services, "myApp", null, setLogger: true, setMetrics: true, setHttpClient: true);
            var provider = services.BuildServiceProvider();
            var destination = new CogniteDestination(
                provider.GetRequiredService<Client>(),
                provider.GetRequiredService<ILogger<CogniteDestination>>(),
                new BaseCogniteConfig(),
                "project");
            return (provider, destination, server);
        }

        [Fact]
        public async Task TestSetupCdfWriter()
        {
            var (provider, destination, server) = GetDestination();
            using var p = provider;

            var result = await destination.SetupCdfWriter("my-integration", extractorId, Parse(), CancellationToken.None);

            Assert.Equal(3, result.Version);
            Assert.Equal(1, server.Calls);
            Assert.Equal("https://greenfield.cognitedata.com/api/v1/projects/project/cdfwriter/setup", server.LastUrl);
            var body = JsonNode.Parse(server.LastBody!)!;
            var expected = JsonNode.Parse(@"{
                ""integrationId"": ""my-integration"",
                ""extractorType"": ""cognite-opcua"",
                ""extractorVersion"": ""1.0.0"",
                ""merge"": ""preserve"",
                ""mappings"": [
                    {
                        ""externalId"": ""fba8cb22-e44a-4ee1-9282-57ce84f23d7c"",
                        ""name"": ""Norway time series"",
                        ""description"": ""Route Norwegian sites to their own spaces"",
                        ""kind"": ""spaceRouting"",
                        ""resources"": {
                            ""CogniteTimeseries"": {
                                ""parameters"": {
                                    ""property"": [""externalId""],
                                    ""rules"": [
                                        { ""pattern"": ""nor-oslo-.*"", ""space"": ""sp-oslo"" },
                                        { ""pattern"": ""nor-.*"", ""space"": ""sp-norway"" }
                                    ],
                                    ""default"": ""sp-other""
                                },
                                ""properties"": ""{ \""properties\"": input.properties }\n"",
                                ""autoCreateDirectRelations"": false
                            },
                            ""CogniteSourceSystem"": { ""parameters"": { ""default"": ""sp-norway"" } }
                        }
                    },
                    {
                        ""externalId"": ""7e3b9a52-1c4d-4f8a-9b6e-0d2c5f8a1e93"",
                        ""name"": ""Norway time series (state series)"",
                        ""kind"": ""spaceRouting"",
                        ""apiVersion"": ""beta"",
                        ""resources"": {
                            ""CogniteTimeseries"": {
                                ""parameters"": {
                                    ""property"": [""extractedData"", ""site""],
                                    ""rules"": [{ ""pattern"": ""oslo"", ""space"": ""sp-oslo"" }],
                                    ""default"": ""sp-other""
                                }
                            },
                            ""CogniteStateSet"": { ""parameters"": { ""default"": ""sp-norway"" } }
                        }
                    }
                ],
                ""bindings"": [
                    { ""taskGroupId"": ""timeseries-write-path"", ""mappingId"": ""fba8cb22-e44a-4ee1-9282-57ce84f23d7c"" },
                    { ""taskId"": ""Browse OPC-UA Node Hierarchy"", ""mappingId"": ""7e3b9a52-1c4d-4f8a-9b6e-0d2c5f8a1e93"" },
                    { ""taskId"": ""Stream data to CDF"", ""mappingId"": ""7e3b9a52-1c4d-4f8a-9b6e-0d2c5f8a1e93"" }
                ]
            }");
            Assert.True(JsonNode.DeepEquals(expected, body), body.ToJsonString());
        }

        [Fact]
        public async Task TestPushCdfWriterPayload()
        {
            var (provider, destination, server) = GetDestination();
            using var p = provider;
            server.Body = @"{
                ""data"": [{
                    ""taskId"": ""Stream data to CDF"",
                    ""resources"": {
                        ""CogniteTimeseries"": {
                            ""datapoints"": { ""mappingId"": ""m1"", ""status"": 200 },
                            ""upsert"": { ""mappingId"": ""m1"", ""status"": 409, ""body"": { ""error"": ""conflict"" } },
                            ""delete"": { ""mappingId"": ""m1"" }
                        }
                    }
                }]
            }";

            var task = new CdfWriterTaskData { TaskId = "Stream data to CDF" };
            task.AddResource("CogniteTimeseries", new CdfWriterResourceOperations
            {
                Datapoints = new[]
                {
                    new CdfWriterDatapointsItem
                    {
                        ExternalId = "ts1",
                        Type = "numeric",
                        Datapoints = new[] { new CdfWriterDatapoint { Timestamp = 1000, Value = MultiValue.Create(1.5) } },
                    }
                },
            });
            var response = await destination.PushCdfWriterPayload("my-integration", 3, new[] { task }, CancellationToken.None);

            Assert.Equal(1, server.Calls);
            Assert.EndsWith("/cdfwriter/payload", server.LastUrl, StringComparison.Ordinal);
            var body = JsonNode.Parse(server.LastBody!)!;
            Assert.Equal("my-integration", body["integrationId"]!.GetValue<string>());
            // The config revision from setup is sent with the request.
            Assert.Equal(3, body["version"]!.GetValue<int>());
            Assert.Equal("Stream data to CDF", body["data"]![0]!["taskId"]!.GetValue<string>());
            Assert.Equal("ts1", body["data"]![0]!["resources"]!["CogniteTimeseries"]!["datapoints"]![0]!["externalId"]!.GetValue<string>());

            // Only the operation that reported a failing status is a failure.
            var failure = Assert.Single(response.GetFailures());
            Assert.Equal("Stream data to CDF", failure.TaskId);
            Assert.Equal("CogniteTimeseries", failure.Resource);
            Assert.Equal("upsert", failure.Operation);
            Assert.Equal(409, failure.Result.Status);
        }

        private static string PayloadResult(int status)
        {
            return @"{""data"":[{""taskId"":""t"",""resources"":{""CogniteTimeseries"":{""delete"":{""status"":" + status + "}}}}]}";
        }

        // Four attempts, that is the first call and three retries.
        private static readonly RetryUtilConfig _fastRetries =
            new RetryUtilConfig { MaxTries = 4, InitialDelay = "1ms", MaxDelay = "10ms" };

        [Fact]
        public async Task TestPushCdfWriterPayloadRetriesRetryableFailures()
        {
            var (provider, destination, server) = GetDestination();
            using var p = provider;
            server.Bodies.Enqueue(PayloadResult(503));
            server.Bodies.Enqueue(PayloadResult(429));
            server.Bodies.Enqueue(PayloadResult(200));

            var response = await destination.PushCdfWriterPayload(
                "my-integration", 3, new[] { TaskWithDelete("t") }, CancellationToken.None, _fastRetries);

            Assert.Equal(3, server.Calls);
            Assert.Empty(response.GetFailures());
        }

        [Fact]
        public async Task TestPushCdfWriterPayloadReturnsFailuresWhenRetriesRunOut()
        {
            var (provider, destination, server) = GetDestination();
            using var p = provider;
            server.Body = PayloadResult(503);

            var response = await destination.PushCdfWriterPayload(
                "my-integration", 3, new[] { TaskWithDelete("t") }, CancellationToken.None, _fastRetries);

            // The first call and three retries.
            Assert.Equal(4, server.Calls);
            Assert.Equal(503, Assert.Single(response.GetFailures()).Result.Status);
        }

        [Theory]
        [InlineData(400)]
        [InlineData(401)]
        [InlineData(404)]
        [InlineData(409)]
        public async Task TestPushCdfWriterPayloadDoesNotRetryOtherFailures(int status)
        {
            var (provider, destination, server) = GetDestination();
            using var p = provider;
            server.Body = PayloadResult(status);

            var response = await destination.PushCdfWriterPayload(
                "my-integration", 3, new[] { TaskWithDelete("t") }, CancellationToken.None, _fastRetries);

            Assert.Equal(1, server.Calls);
            Assert.Equal(status, Assert.Single(response.GetFailures()).Result.Status);
        }

        [Theory]
        [InlineData(408, true)]
        [InlineData(429, true)]
        [InlineData(500, true)]
        [InlineData(503, true)]
        [InlineData(400, false)]
        [InlineData(403, false)]
        [InlineData(409, false)]
        [InlineData(200, false)]
        [InlineData(null, false)]
        public void TestIsRetryableStatus(int? status, bool expected)
        {
            Assert.Equal(expected, CdfWriterExtensions.IsRetryableStatus(status));
        }

        private static CdfWriterTaskData TaskWithPoints(string id, string type, params CdfWriterDatapoint[] points)
        {
            var task = new CdfWriterTaskData { TaskId = "t" };
            task.AddResource("CogniteTimeseries", new CdfWriterResourceOperations
            {
                Datapoints = new[] { new CdfWriterDatapointsItem { ExternalId = id, Type = type, Datapoints = points } },
            });
            return task;
        }

        private static CdfWriterDatapoint Point(long ts, MultiValue? value, string? text = null, StatusCode? status = null)
            => new CdfWriterDatapoint { Timestamp = ts, Value = value, StringValue = text, Status = status };

        private static JsonArray SentPoints(SetupServer server)
            => JsonNode.Parse(server.LastBody!)!["data"]![0]!["resources"]!["CogniteTimeseries"]!["datapoints"]![0]!["datapoints"]!.AsArray();

        [Fact]
        public async Task TestPushCdfWriterPayloadCleansNumericDatapoints()
        {
            var (provider, destination, server) = GetDestination();
            using var p = provider;
            server.Body = PayloadResult(200);

            await destination.PushCdfWriterPayload("my-integration", 3, new[]
            {
                TaskWithPoints("ts", "numeric",
                    Point(1000, MultiValue.Create(1.0)),
                    Point(2000, MultiValue.Create(1e101)),
                    Point(3000, MultiValue.Create(double.NegativeInfinity)),
                    Point(4000, MultiValue.Create(double.NaN)),
                    Point(5000, MultiValue.Create(2.0)),
                    // Out of the range of CDF.
                    Point(5000000000000L, MultiValue.Create(3.0)),
                    // Bad points may be missing a value.
                    Point(6000, null, status: StatusCode.Bad)),
            }, CancellationToken.None, nanReplacement: -1);

            var sent = SentPoints(server);
            Assert.Equal(new[] { 1000L, 2000, 3000, 4000, 5000, 6000 }, sent.Select(x => x!["timestamp"]!.GetValue<long>()));
            Assert.Equal(1e100, sent[1]!["value"]!.GetValue<double>());
            Assert.Equal(-1e100, sent[2]!["value"]!.GetValue<double>());
            Assert.Equal(-1, sent[3]!["value"]!.GetValue<double>());
        }

        [Fact]
        public async Task TestPushCdfWriterPayloadDropsNaNWithoutReplacement()
        {
            var (provider, destination, server) = GetDestination();
            using var p = provider;
            server.Body = PayloadResult(200);

            await destination.PushCdfWriterPayload("my-integration", 3, new[]
            {
                TaskWithPoints("ts", "numeric", Point(1000, MultiValue.Create(double.NaN)), Point(2000, MultiValue.Create(1.0))),
            }, CancellationToken.None);

            Assert.Equal(2000, Assert.Single(SentPoints(server))!["timestamp"]!.GetValue<long>());
        }

        [Fact]
        public async Task TestPushCdfWriterPayloadCleansStringAndStateDatapoints()
        {
            var (provider, destination, server) = GetDestination();
            using var p = provider;
            server.Body = PayloadResult(200);

            await destination.PushCdfWriterPayload("my-integration", 3, new[]
            {
                TaskWithPoints("s", "string", Point(1000, MultiValue.Create(new string('a', 2000)))),
            }, CancellationToken.None);
            Assert.Equal(1023, Assert.Single(SentPoints(server))!["value"]!.GetValue<string>().Length);

            await destination.PushCdfWriterPayload("my-integration", 3, new[]
            {
                TaskWithPoints("st", "state",
                    Point(1000, MultiValue.Create(1L), new string('a', 2000)),
                    Point(2000, MultiValue.Create(long.MaxValue)),
                    Point(3000, MultiValue.Create(2L), "ok")),
            }, CancellationToken.None);
            var sent = SentPoints(server);
            Assert.Equal(2, sent.Count);
            // The oversized string is dropped, the state is kept.
            Assert.Null(sent[0]!["stringValue"]);
            Assert.Equal(1, sent[0]!["value"]!.GetValue<long>());
            Assert.Equal("ok", sent[1]!["stringValue"]!.GetValue<string>());
        }

        [Fact]
        public async Task TestPushCdfWriterPayloadRemoveModeDoesNotRepair()
        {
            var (provider, destination, server) = GetDestination();
            using var p = provider;
            server.Body = PayloadResult(200);

            await destination.PushCdfWriterPayload("my-integration", 3, new[]
            {
                TaskWithPoints("ts", "numeric", Point(1000, MultiValue.Create(1e101)), Point(2000, MultiValue.Create(1.0))),
            }, CancellationToken.None, sanitation: SanitationMode.Remove, nanReplacement: 0);

            Assert.Equal(2000, Assert.Single(SentPoints(server))!["timestamp"]!.GetValue<long>());
        }

        [Fact]
        public async Task TestPushCdfWriterPayloadNoSanitation()
        {
            var (provider, destination, server) = GetDestination();
            using var p = provider;
            server.Body = PayloadResult(200);

            await destination.PushCdfWriterPayload("my-integration", 3, new[]
            {
                TaskWithPoints(new string('x', 300), "numeric", Point(1000, MultiValue.Create(1e101))),
            }, CancellationToken.None, sanitation: SanitationMode.None);

            Assert.Equal(1, server.Calls);
            Assert.Equal(1e101, SentPoints(server)[0]!["value"]!.GetValue<double>());
        }

        [Fact]
        public async Task TestPushCdfWriterPayloadSkipsLongExternalIds()
        {
            var (provider, destination, server) = GetDestination();
            using var p = provider;
            server.Body = PayloadResult(200);

            var task = new CdfWriterTaskData { TaskId = "t" };
            task.AddResource("CogniteTimeseries", new CdfWriterResourceOperations
            {
                Upsert = new[]
                {
                    new CdfWriterUpsertItem { ExternalId = new string('a', 255) },
                    new CdfWriterUpsertItem { ExternalId = new string('a', 256) },
                    // Under 255 characters, over 256 bytes.
                    new CdfWriterUpsertItem { ExternalId = new string('\u00e5', 200) },
                },
            });
            await destination.PushCdfWriterPayload("my-integration", 3, new[] { task }, CancellationToken.None);

            var upserts = JsonNode.Parse(server.LastBody!)!["data"]![0]!["resources"]!["CogniteTimeseries"]!["upsert"]!.AsArray();
            Assert.Equal(255, Assert.Single(upserts)!["externalId"]!.GetValue<string>().Length);
        }

        [Fact]
        public async Task TestPushCdfWriterPayloadSendsNothingWhenEverythingIsRemoved()
        {
            var (provider, destination, server) = GetDestination();
            using var p = provider;

            var response = await destination.PushCdfWriterPayload("my-integration", 3, new[]
            {
                TaskWithPoints("ts", "numeric", Point(1000, MultiValue.Create(double.NaN))),
            }, CancellationToken.None);

            Assert.Equal(0, server.Calls);
            Assert.Empty(response.GetFailures());
        }

        private static CdfWriterTaskData TaskWithUpserts(params string[] ids)
        {
            var task = new CdfWriterTaskData { TaskId = "t" };
            task.AddResource("CogniteTimeseries", new CdfWriterResourceOperations
            {
                Upsert = ids.Select(id => new CdfWriterUpsertItem { ExternalId = id }).ToList(),
            });
            return task;
        }

        private static string ValidationFailureAt(params (int Index, string Reason)[] errors)
        {
            var list = string.Join(",", errors.Select(e =>
                @"{""dataIndex"":0,""taskId"":""t"",""resource"":""CogniteTimeseries"",""operation"":""upsert"",""itemIndex"":" + e.Index + @",""reason"":""" + e.Reason + @"""}"));
            return @"{""error"":{""code"":422,""message"":""payload validation failed"",""errors"":[" + list + "]}}";
        }

        private static string[] SentUpserts(string body)
            => JsonNode.Parse(body)!["data"]![0]!["resources"]!["CogniteTimeseries"]!["upsert"]!.AsArray()
                .Select(x => x!["externalId"]!.GetValue<string>()).ToArray();

        [Fact]
        public async Task TestPushCdfWriterPayloadRemovesRejectedItemsAndResends()
        {
            var (provider, destination, server) = GetDestination();
            using var p = provider;
            server.Statuses.Enqueue(HttpStatusCode.UnprocessableEntity);
            server.Bodies.Enqueue(ValidationFailureAt((1, "bad type `numeric0`"), (3, "bad type `numeic`")));
            server.Bodies.Enqueue(PayloadResult(200));

            var response = await destination.PushCdfWriterPayload(
                "my-integration", 3, new[] { TaskWithUpserts("a", "b", "c", "d") }, CancellationToken.None, _fastRetries);

            Assert.Equal(2, server.Calls);
            Assert.Equal(new[] { "a", "c" }, SentUpserts(server.LastBody!));
            Assert.Empty(response.GetFailures());
            Assert.Equal(new[] { 1, 3 }, response.Rejected.Select(r => r.ItemIndex));
            Assert.Equal(new[] { "b", "d" }, response.Rejected.Select(r => r.ExternalId));
            Assert.Equal("upsert", response.Rejected[0].Operation);
            Assert.Contains("numeric0", response.Rejected[0].Reason, StringComparison.Ordinal);
        }

        [Fact]
        public async Task TestPushCdfWriterPayloadRejectedItemsAreReportedByInputPosition()
        {
            var (provider, destination, server) = GetDestination();
            using var p = provider;
            // The first item is removed by sanitation, so the CDF writer counts the item at input position 2 as 1.
            server.Statuses.Enqueue(HttpStatusCode.UnprocessableEntity);
            server.Bodies.Enqueue(ValidationFailureAt((1, "bad")));
            server.Bodies.Enqueue(PayloadResult(200));

            var response = await destination.PushCdfWriterPayload(
                "my-integration", 3, new[] { TaskWithUpserts(new string('x', 300), "ok", "bad") }, CancellationToken.None, _fastRetries);

            Assert.Equal(new[] { "ok" }, SentUpserts(server.LastBody!));
            // The long external id is reported as removed by the sanitation, at its input position.
            Assert.Equal(new[] { 0, 2 }, response.Rejected.Select(r => r.ItemIndex));
            Assert.Equal("bad", response.Rejected[1].ExternalId);
        }

        [Fact]
        public async Task TestPushCdfWriterPayloadRemapsResultIndexesToInput()
        {
            var (provider, destination, server) = GetDestination();
            using var p = provider;
            // The first input item is removed by sanitation, so Charon reports input item 2 as 1.
            server.Body = @"{""data"":[{""taskId"":""t"",""resources"":{""CogniteTimeseries"":{""upsert"":{""status"":200,"
                + @"""typeMismatches"":[{""itemIndex"":1,""space"":""s"",""externalId"":""c"",""requestedType"":""string"",""storedType"":""numeric""}],"
                + @"""placementConflicts"":[{""itemIndex"":0,""externalId"":""b"",""recordedSpace"":""a"",""evaluatedSpace"":""b""}]}}}}]}";

            var response = await destination.PushCdfWriterPayload(
                "my-integration", 3, new[] { TaskWithUpserts(new string('x', 300), "b", "c") }, CancellationToken.None);

            var result = response.Data!.First().Resources!["CogniteTimeseries"]["upsert"];
            Assert.Equal(2, Assert.Single(result.TypeMismatches!).ItemIndex);
            Assert.Equal(1, Assert.Single(result.PlacementConflicts!).ItemIndex);
        }

        [Fact]
        public async Task TestPushCdfWriterPayloadReportsItemsRemovedBySanitation()
        {
            var (provider, destination, server) = GetDestination();
            using var p = provider;
            server.Body = PayloadResult(200);

            var response = await destination.PushCdfWriterPayload("my-integration", 3, new[]
            {
                TaskWithPoints("nan", "numeric", Point(1000, MultiValue.Create(double.NaN))),
            }, CancellationToken.None);

            Assert.Equal(0, server.Calls);
            var rejected = Assert.Single(response.Rejected);
            Assert.Equal("nan", rejected.ExternalId);
            Assert.Equal("datapoints", rejected.Operation);
            Assert.Equal(0, rejected.ItemIndex);
        }

        [Fact]
        public async Task TestPushCdfWriterPayloadRemovesDatapointsOfRejectedUpsert()
        {
            var (provider, destination, server) = GetDestination();
            using var p = provider;
            server.Statuses.Enqueue(HttpStatusCode.UnprocessableEntity);
            server.Bodies.Enqueue(ValidationFailureAt((0, "bad")));
            server.Bodies.Enqueue(PayloadResult(200));

            var task = new CdfWriterTaskData { TaskId = "t" };
            task.AddResource("CogniteTimeseries", new CdfWriterResourceOperations
            {
                Upsert = new[] { new CdfWriterUpsertItem { ExternalId = "a" }, new CdfWriterUpsertItem { ExternalId = "b" } }.ToList(),
                Datapoints = new[]
                {
                    new CdfWriterDatapointsItem { ExternalId = "a", Type = "numeric", Datapoints = new[] { Point(1000, MultiValue.Create(1.0)) } },
                    new CdfWriterDatapointsItem { ExternalId = "b", Type = "numeric", Datapoints = new[] { Point(1000, MultiValue.Create(1.0)) } },
                },
            });
            var response = await destination.PushCdfWriterPayload("my-integration", 3, new[] { task }, CancellationToken.None, _fastRetries);

            var resource = JsonNode.Parse(server.LastBody!)!["data"]![0]!["resources"]!["CogniteTimeseries"]!;
            Assert.Equal("b", Assert.Single(resource["upsert"]!.AsArray())!["externalId"]!.GetValue<string>());
            Assert.Equal("b", Assert.Single(resource["datapoints"]!.AsArray())!["externalId"]!.GetValue<string>());
            Assert.Equal(new[] { "upsert", "datapoints" }, response.Rejected.Select(r => r.Operation));
            Assert.All(response.Rejected, r => Assert.Equal("a", r.ExternalId));
        }

        [Fact]
        public async Task TestPushCdfWriterPayloadAcceptsIntegralDoubleStates()
        {
            var (provider, destination, server) = GetDestination();
            using var p = provider;
            server.Body = PayloadResult(200);

            await destination.PushCdfWriterPayload("my-integration", 3, new[]
            {
                TaskWithPoints("st", "state", Point(1000, MultiValue.Create(2.0)), Point(2000, MultiValue.Create(2.5))),
            }, CancellationToken.None);

            var sent = Assert.Single(SentPoints(server))!;
            Assert.Equal(1000, sent["timestamp"]!.GetValue<long>());
            Assert.Equal(2, sent["value"]!.GetValue<long>());
        }

        [Fact]
        public async Task TestPushCdfWriterPayloadSendsNothingWhenEveryItemIsRejected()
        {
            var (provider, destination, server) = GetDestination();
            using var p = provider;
            server.Status = HttpStatusCode.UnprocessableEntity;
            server.Body = ValidationFailureAt((0, "bad"));

            var response = await destination.PushCdfWriterPayload(
                "my-integration", 3, new[] { TaskWithUpserts("a") }, CancellationToken.None, _fastRetries);

            Assert.Equal(1, server.Calls);
            Assert.Single(response.Rejected);
            Assert.Empty(response.GetFailures());
        }

        [Fact]
        public async Task TestPushCdfWriterPayloadDoesNotChangeTheInput()
        {
            var (provider, destination, server) = GetDestination();
            using var p = provider;
            server.Statuses.Enqueue(HttpStatusCode.UnprocessableEntity);
            server.Bodies.Enqueue(ValidationFailureAt((0, "bad")));
            server.Bodies.Enqueue(PayloadResult(200));
            var task = TaskWithUpserts("a", "b");

            await destination.PushCdfWriterPayload("my-integration", 3, new[] { task }, CancellationToken.None, _fastRetries,
                sanitation: SanitationMode.None);

            Assert.Equal(2, task.Resources!["CogniteTimeseries"].Upsert!.Count());
        }

        private const string ValidationFailure = @"{""error"":{""code"":422,""message"":""payload validation failed"",""errors"":[
            {""dataIndex"":0,""taskId"":""t"",""resource"":""CogniteTimeseries"",""operation"":""upsert"",""itemIndex"":2,""reason"":""properties.type: unknown enum value `numeric0`""},
            {""dataIndex"":0,""taskId"":""t"",""resource"":""CogniteTimeseries"",""operation"":""upsert"",""itemIndex"":4,""reason"":""properties.type: unknown enum value `numeic`""}]}}";

        [Fact]
        public async Task TestPushCdfWriterPayloadValidationErrors()
        {
            var (provider, destination, server) = GetDestination();
            using var p = provider;
            server.Status = HttpStatusCode.UnprocessableEntity;
            server.Body = ValidationFailure;

            var ex = await Assert.ThrowsAsync<ResponseException>(() => destination.PushCdfWriterPayload(
                "my-integration", 3, new[] { TaskWithDelete("t") }, CancellationToken.None, _fastRetries));

            Assert.Equal(422, ex.Code);
            var errors = ex.GetValidationErrors();
            Assert.Equal(2, errors.Count);
            Assert.Equal(0, errors[0].DataIndex);
            Assert.Equal("t", errors[0].TaskId);
            Assert.Equal("CogniteTimeseries", errors[0].Resource);
            Assert.Equal("upsert", errors[0].Operation);
            Assert.Equal(new int?[] { 2, 4 }, errors.Select(e => e.ItemIndex));
            Assert.Contains("numeric0", errors[0].Reason, StringComparison.Ordinal);
            // The positions of the errors are outside the request, so no item is removed and nothing is sent again.
            Assert.Equal(1, server.Calls);
        }

        [Fact]
        public void TestGetValidationErrorsWithoutErrors()
        {
            Assert.Empty(new ResponseException("failed").GetValidationErrors());
            var ex = new ResponseException("failed")
            {
                AdditionalData = new Dictionary<string, System.Text.Json.JsonElement>()
            };
            ex.AdditionalData["errors"] = System.Text.Json.JsonDocument.Parse("\"not a list\"").RootElement;
            Assert.Empty(ex.GetValidationErrors());
            ex.AdditionalData["errors"] = System.Text.Json.JsonDocument.Parse("[1, {\"itemIndex\": \"x\", \"reason\": \"r\"}]").RootElement;
            var error = Assert.Single(ex.GetValidationErrors());
            Assert.Null(error.ItemIndex);
            Assert.Equal("r", error.Reason);
        }

        [Fact]
        public async Task TestPushCdfWriterPayloadRejected()
        {
            var (provider, destination, server) = GetDestination();
            using var p = provider;
            server.Status = HttpStatusCode.UnprocessableEntity;

            await Assert.ThrowsAsync<ResponseException>(() =>
                destination.PushCdfWriterPayload("my-integration", 3, new[] { TaskWithDelete("t") }, CancellationToken.None));
        }

        private static CdfWriterTaskData TaskWithDelete(string? taskId, bool emptyDelete = false)
        {
            var task = new CdfWriterTaskData { TaskId = taskId };
            task.AddResource("CogniteTimeseries", new CdfWriterResourceOperations
            {
                Delete = emptyDelete ? new List<CdfWriterDeleteItem>() : new[] { new CdfWriterDeleteItem { ExternalId = "ts" } },
            });
            return task;
        }

        public static IEnumerable<object[]> InvalidPayloads()
        {
            yield return new object[] { new List<CdfWriterTaskData>(), "At least one task" };
            yield return new object[] { new List<CdfWriterTaskData> { TaskWithDelete(null) }, "must have a task id" };
            yield return new object[] { new List<CdfWriterTaskData> { TaskWithDelete(" ") }, "must have a task id" };
            yield return new object[] { new List<CdfWriterTaskData> { TaskWithDelete("a"), TaskWithDelete("a") }, "used more than once" };
            yield return new object[] { new List<CdfWriterTaskData> { new CdfWriterTaskData { TaskId = "a" } }, "has no resources" };
            yield return new object[]
            {
                new List<CdfWriterTaskData> { new CdfWriterTaskData(new Dictionary<string, CdfWriterResourceOperations>
                {
                    ["CogniteTimeseries"] = new CdfWriterResourceOperations()
                }) { TaskId = "a" } },
                "has no operations"
            };
            yield return new object[] { new List<CdfWriterTaskData> { TaskWithDelete("a", emptyDelete: true) }, "has an empty operation" };
            yield return new object[] { new List<CdfWriterTaskData> { TaskWith("Unknown", new CdfWriterResourceOperations { Delete = new[] { Del("x") } }) }, "is not supported" };
            // datapoints only exists on CogniteTimeseries, and CogniteAsset only accepts delete.
            yield return new object[] { new List<CdfWriterTaskData> { TaskWith("CogniteSourceSystem", new CdfWriterResourceOperations { Datapoints = new[] { Points("x", "numeric") } }) }, "does not accept the 'datapoints'" };
            yield return new object[] { new List<CdfWriterTaskData> { TaskWith("CogniteAsset", new CdfWriterResourceOperations { Upsert = new[] { new CdfWriterUpsertItem { ExternalId = "x" } } }) }, "does not accept the 'upsert'" };
            yield return new object[] { new List<CdfWriterTaskData> { TaskWith("CogniteTimeseries", new CdfWriterResourceOperations { Upsert = new[] { new CdfWriterUpsertItem() } }) }, "must have an external id" };
            yield return new object[] { new List<CdfWriterTaskData> { TaskWith("CogniteTimeseries", new CdfWriterResourceOperations { Datapoints = new[] { Points("x", "float") } }) }, "must have a type of" };
            yield return new object[] { new List<CdfWriterTaskData> { TaskWith("CogniteTimeseries", new CdfWriterResourceOperations { Datapoints = new[] { new CdfWriterDatapointsItem { ExternalId = "x", Type = "numeric", Datapoints = new List<CdfWriterDatapoint>() } } }) }, "has no data points" };
            // Edge deletes must be explicit, node deletes may not claim to be edges.
            yield return new object[] { new List<CdfWriterTaskData> { TaskWith("edges", new CdfWriterResourceOperations { Delete = new[] { Del("e") } }) }, "instance type 'edge'" };
            yield return new object[] { new List<CdfWriterTaskData> { TaskWith("CogniteTimeseries", new CdfWriterResourceOperations { Delete = new[] { Del("x", "edge") } }) }, "instance type 'node'" };
        }

        private static CdfWriterTaskData TaskWith(string resource, CdfWriterResourceOperations ops)
        {
            var task = new CdfWriterTaskData { TaskId = "t" };
            task.AddResource(resource, ops);
            return task;
        }

        private static CdfWriterDeleteItem Del(string externalId, string? instanceType = null) =>
            new CdfWriterDeleteItem { ExternalId = externalId, InstanceType = instanceType };

        private static CdfWriterDatapointsItem Points(string externalId, string type) => new CdfWriterDatapointsItem
        {
            ExternalId = externalId,
            Type = type,
            Datapoints = new[] { new CdfWriterDatapoint { Timestamp = 1000, Value = MultiValue.Create(1.0) } },
        };

        [Theory]
        [MemberData(nameof(InvalidPayloads))]
        public async Task TestPushCdfWriterPayloadInvalid(List<CdfWriterTaskData> data, string expected)
        {
            var (provider, destination, server) = GetDestination();
            using var p = provider;

            var ex = await Assert.ThrowsAsync<ArgumentException>(() =>
                destination.PushCdfWriterPayload("my-integration", 3, data, CancellationToken.None));
            Assert.Contains(expected, ex.Message, StringComparison.Ordinal);
            // Nothing is sent for an invalid request.
            Assert.Equal(0, server.Calls);
        }

        [Theory]
        [InlineData(HttpStatusCode.BadRequest, typeof(ConfigurationException))]
        [InlineData(HttpStatusCode.Unauthorized, typeof(CogniteUtilsException))]
        [InlineData(HttpStatusCode.Forbidden, typeof(CogniteUtilsException))]
        [InlineData(HttpStatusCode.NotFound, typeof(CogniteUtilsException))]
        [InlineData(HttpStatusCode.UnprocessableEntity, typeof(ConfigurationException))]
        [InlineData(HttpStatusCode.RequestTimeout, typeof(CogniteUtilsException))]
        [InlineData(HttpStatusCode.TooManyRequests, typeof(CogniteUtilsException))]
        [InlineData(HttpStatusCode.InternalServerError, typeof(CogniteUtilsException))]
        public async Task TestSetupCdfWriterFailures(HttpStatusCode status, Type expected)
        {
            var (provider, destination, server) = GetDestination();
            using var p = provider;
            server.Status = status;

            var exc = await Assert.ThrowsAsync(expected, () =>
                destination.SetupCdfWriter("my-integration", extractorId, Valid(), CancellationToken.None));
            Assert.Contains("cdf-writer", exc.Message, StringComparison.Ordinal);
            Assert.Contains("test failure", exc.Message, StringComparison.Ordinal);
        }

        [Fact]
        public async Task TestSetupCdfWriterArguments()
        {
            var (provider, destination, server) = GetDestination();
            using var p = provider;

            await Assert.ThrowsAsync<ArgumentException>(() =>
                destination.SetupCdfWriter("", extractorId, Valid(), CancellationToken.None));
            await Assert.ThrowsAsync<ArgumentException>(() =>
                destination.SetupCdfWriter("i", new ExtractorId { ExternalId = "x" }, Valid(), CancellationToken.None));
            await Assert.ThrowsAsync<ArgumentNullException>(() =>
                destination.SetupCdfWriter("i", extractorId, null!, CancellationToken.None));
            Assert.Equal(0, server.Calls);
        }
    }
}
