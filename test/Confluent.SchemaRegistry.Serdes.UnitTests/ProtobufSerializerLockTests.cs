// Copyright 2026 Confluent Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Refer to LICENSE for more information.

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Reflection;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Confluent.Kafka;
using Example;
using Newtonsoft.Json;
using Newtonsoft.Json.Linq;
using Xunit;

namespace Confluent.SchemaRegistry.Serdes.UnitTests
{
    /// <summary>
    ///     Tests when <see cref="ProtobufSerializer{T}" /> takes its lock, and that it is still
    ///     correct when it doesn't. They use the real caching client over a fake registry, since
    ///     the serializer relies on that client's caches.
    /// </summary>
    public class ProtobufSerializerLockTests
    {
        private static readonly Person Message = new Person { Name = "awesome" };

        private static SerializationContext Context(string topic) =>
            new SerializationContext(MessageComponentType.Value, topic, new Headers());

        private static int SchemaIdOf(byte[] bytes) =>
            IPAddress.NetworkToHostOrder(BitConverter.ToInt32(bytes, 1));

        private static ProtobufSerializerConfig Config(string mode)
        {
            switch (mode)
            {
                case "register":
                    return new ProtobufSerializerConfig();
                case "lookup":
                    return new ProtobufSerializerConfig { AutoRegisterSchemas = false };
                case "latest":
                    return new ProtobufSerializerConfig { AutoRegisterSchemas = false, UseLatestVersion = true };
                case "metadata":
                    return new ProtobufSerializerConfig
                    {
                        AutoRegisterSchemas = false,
                        UseLatestWithMetadata = new Dictionary<string, string> { ["env"] = "prod" }
                    };
                case "id":
                    return new ProtobufSerializerConfig { AutoRegisterSchemas = false, UseSchemaId = 1 };
                default:
                    throw new ArgumentException(mode);
            }
        }

        public static TheoryData<string> Modes => new TheoryData<string>("register", "lookup", "latest", "metadata", "id");

        [Theory]
        [MemberData(nameof(Modes))]
        public async Task CachedSchemaDoesNotWaitForLock(string mode)
        {
            using var registry = new FakeRegistry();
            using var client = registry.CreateClient();
            var serializer = new LockableSerializer(client, Config(mode));
            var expected = await serializer.SerializeAsync(Message, Context("topic"));
            var requests = registry.Requests.Count;

            await serializer.Lock.WaitAsync(TestContext.Current.CancellationToken);
            try
            {
                var task = serializer.SerializeAsync(Message, Context("topic"));

                Assert.True(task.IsCompleted);
                Assert.Equal(expected, await task);
            }
            finally
            {
                serializer.Lock.Release();
            }

            Assert.Equal(requests, registry.Requests.Count);
        }

        [Theory]
        [MemberData(nameof(Modes))]
        public async Task ConcurrentFirstSendsDoNotRepeatRequests(string mode)
        {
            using var registry = new FakeRegistry { Delay = TimeSpan.FromMilliseconds(50) };
            using var client = registry.CreateClient();
            var serializer = new ProtobufSerializer<Person>(client, Config(mode));

            await Task.WhenAll(Enumerable.Range(0, 100).Select(_ =>
                Task.Run(() => serializer.SerializeAsync(Message, Context("topic")))));

            // Includes the lookup for the subject name, which the client doesn't cache.
            Assert.NotEmpty(registry.Requests);
            Assert.Equal(registry.Requests.Distinct(), registry.Requests);
        }

        [Theory]
        [MemberData(nameof(Modes))]
        public async Task ConcurrentSendsToSeveralSubjectsUseTheirOwnSchemaIds(string mode)
        {
            using var registry = new FakeRegistry();
            using var client = registry.CreateClient();
            var serializer = new ProtobufSerializer<Person>(client, Config(mode));

            await Task.WhenAll(Enumerable.Range(0, 2000).Select(i => Task.Run(async () =>
            {
                var topic = $"topic{i % 8}";
                var bytes = await serializer.SerializeAsync(Message, Context(topic));
                Assert.Equal(registry.IdFor($"{topic}-value"), SchemaIdOf(bytes));
            })));
        }

        [Fact]
        public async Task SubjectNameChangeUsesNewSubject()
        {
            using var registry = new FakeRegistry();
            using var client = registry.CreateClient();
            var subject = "subject1";
            var serializer = new LockableSerializer(client, Config("register"), (context, recordType) => subject);
            Assert.Equal(registry.IdFor("subject1"), SchemaIdOf(await serializer.SerializeAsync(Message, Context("topic"))));

            subject = "subject2";

            Assert.Equal(registry.IdFor("subject2"), SchemaIdOf(await serializer.SerializeAsync(Message, Context("topic"))));
            Assert.Equal(1, serializer.Lock.CurrentCount);
        }

        [Theory]
        [MemberData(nameof(Modes))]
        public async Task FailedFirstLookupIsRetried(string mode)
        {
            using var registry = new FakeRegistry { Fail = true };
            using var client = registry.CreateClient();
            var serializer = new LockableSerializer(client, Config(mode));
            await Assert.ThrowsAsync<SchemaRegistryException>(() => serializer.SerializeAsync(Message, Context("topic")));

            // The topic must still need the lock.
            await serializer.Lock.WaitAsync(TestContext.Current.CancellationToken);
            registry.Fail = false;
            var retry = serializer.SerializeAsync(Message, Context("topic"));
            await Task.Delay(50, TestContext.Current.CancellationToken);
            Assert.False(retry.IsCompleted);
            serializer.Lock.Release();

            Assert.Equal(registry.IdFor("topic-value"), SchemaIdOf(await retry));
        }

        [Theory]
        [InlineData("latest")]
        [InlineData("metadata")]
        public async Task NewVersionIsUsedAfterLatestCacheExpires(string mode)
        {
            using var registry = new FakeRegistry();
            using var client = registry.CreateClient(latestCacheTtlSecs: 1);
            var serializer = new ProtobufSerializer<Person>(client, Config(mode));
            var before = SchemaIdOf(await serializer.SerializeAsync(Message, Context("topic")));

            registry.IdOffset = 1000;
            await Task.Delay(1500, TestContext.Current.CancellationToken);
            registry.Requests.Clear();
            registry.Delay = TimeSpan.FromMilliseconds(50);
            var after = await Task.WhenAll(Enumerable.Range(0, 100).Select(_ =>
                Task.Run(() => serializer.SerializeAsync(Message, Context("topic")))));

            Assert.All(after, bytes => Assert.Equal(before + 1000, SchemaIdOf(bytes)));
            Assert.Single(registry.Requests);
        }

        private sealed class LockableSerializer : ProtobufSerializer<Person>
        {
            public LockableSerializer(ISchemaRegistryClient client, ProtobufSerializerConfig config,
                Func<SerializationContext, string, string> subjectName = null) : base(client, config)
            {
                if (subjectName != null)
                {
                    subjectNameStrategy = (context, recordType) => new ValueTask<string>(subjectName(context, recordType));
                }
            }

            public SemaphoreSlim Lock => serdeMutex;
        }

        /// <summary>
        ///     Answers the registry requests that the serializer makes, with a different schema id
        ///     for each subject, and records them.
        /// </summary>
        private sealed class FakeRegistry : HttpMessageHandler
        {
            private const string SchemaString = @"syntax = ""proto3"";
            package example;

            message Person {
                string favorite_color = 1;
                int32 favorite_number = 2;
                string name = 3;
                oneof pii_oneof {
                    int32 oneof_int32 = 4;
                    string oneof_string = 5;
                }
            }";

            private readonly ConcurrentDictionary<string, int> ids = new ConcurrentDictionary<string, int>();
            private int lastId;

            public ConcurrentQueue<string> Requests { get; } = new ConcurrentQueue<string>();
            public TimeSpan Delay { get; set; }
            public volatile bool Fail;
            public volatile int IdOffset;

            public int IdFor(string subject) => ids.GetOrAdd(subject, _ => Interlocked.Increment(ref lastId)) + IdOffset;

            public CachedSchemaRegistryClient CreateClient(int latestCacheTtlSecs = -1)
            {
                var client = new CachedSchemaRegistryClient(new SchemaRegistryConfig
                {
                    Url = "http://localhost:8081",
                    LatestCacheTtlSecs = latestCacheTtlSecs
                });
                var flags = BindingFlags.Instance | BindingFlags.NonPublic;
                var rest = (RestService)typeof(CachedSchemaRegistryClient).GetField("restService", flags).GetValue(client);
                var clients = typeof(RestService).GetField("clients", flags);
                ((List<HttpClient>)clients.GetValue(rest)).ForEach(c => c.Dispose());
                clients.SetValue(rest, new List<HttpClient>
                {
                    new HttpClient(this, disposeHandler: false) { BaseAddress = new Uri("http://localhost:8081/") }
                });
                return client;
            }

            protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
            {
                Requests.Enqueue($"{request.Method} {request.RequestUri.PathAndQuery}");
                if (Delay > TimeSpan.Zero)
                {
                    await Task.Delay(Delay, cancellationToken).ConfigureAwait(false);
                }

                var path = request.RequestUri.AbsolutePath.Trim('/').Split('/');
                if (path[0] == "associations" || Fail)
                {
                    return Respond(HttpStatusCode.NotFound, new JObject { ["error_code"] = 40401, ["message"] = "Not found" });
                }

                var schema = new JObject { ["schemaType"] = "PROTOBUF", ["schema"] = SchemaString };
                if (path[0] == "subjects")
                {
                    schema["subject"] = path[1];
                    schema["version"] = 1;
                    schema["id"] = IdFor(path[1]);
                }

                return Respond(HttpStatusCode.OK, schema);
            }

            private static HttpResponseMessage Respond(HttpStatusCode status, JObject body) =>
                new HttpResponseMessage(status)
                {
                    Content = new StringContent(body.ToString(Formatting.None), Encoding.UTF8, "application/json")
                };
        }
    }
}
