using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Reflection;
using System.Text;
using System.Threading.Tasks;
using Amazon.CloudWatchLogs.Model;
using Amazon.Runtime;
using AWS.Logger.Core;
using Xunit;

namespace AWS.Logger.UnitTests
{
    public class FlushWhenServiceDoesNotAnswerTests
    {
        private const string LogGroup = "FlushTestGroup";
        private const string DescribeLogGroups = "DescribeLogGroups";
        private const string CreateLogStream = "CreateLogStream";
        private const string PutLogEvents = "PutLogEvents";

        private static readonly TimeSpan FlushTimeout = TimeSpan.FromSeconds(2);
        private static readonly TimeSpan ShortestFullWait = TimeSpan.FromSeconds(1.7);
        private static readonly TimeSpan LongestImmediateReturn = TimeSpan.FromSeconds(1);
        private static readonly TimeSpan TestStepTimeout = TimeSpan.FromSeconds(30);
        private static readonly TimeSpan SlowAnswerDelay = TimeSpan.FromMilliseconds(500);
        // The logger only starts a second setup attempt after it has handled the failure of the first
        private const int SetupAttemptsThatProveOneFailed = 2;
        // One request for the message that proves the stream is set up, then one for the first test message
        private const int RequestsUntilFirstMessageIsBeingSent = 2;

        [Fact]
        public async Task FlushWaitsUntilTheMessageIsSent()
        {
            using (var server = new FakeLogService())
            {
                AWSLoggerCore core = await CreateCoreWithStreamSetUpAsync(server);
                try
                {
                    server.Delay(PutLogEvents, SlowAnswerDelay);

                    core.AddMessage("first message");
                    core.Flush();

                    Assert.True(server.HasAnswered(PutLogEvents, "first message"));
                }
                finally
                {
                    core.Close();
                }
            }
        }

        [Fact]
        public async Task CloseDoesNotWaitAgainForMessagesAFlushGaveUpOn()
        {
            using (var server = new FakeLogService())
            {
                AWSLoggerCore core = await CreateCoreWithStreamSetUpAsync(server);
                try
                {
                    server.Hold(PutLogEvents);
                    core.AddMessage("first message");

                    Assert.True(TimeOf(core.Flush) >= ShortestFullWait);
                    Assert.True(TimeOf(core.Close) <= LongestImmediateReturn);
                }
                finally
                {
                    server.ReleaseHeldRequests();
                    core.Close();
                }
            }
        }

        [Fact]
        public async Task CloseWaitsForAMessageQueuedAfterAFlushGaveUp()
        {
            using (var server = new FakeLogService())
            {
                AWSLoggerCore core = await CreateCoreWithStreamSetUpAsync(server);
                try
                {
                    server.Hold(PutLogEvents);
                    core.AddMessage("first message");
                    Assert.True(TimeOf(core.Flush) >= ShortestFullWait);

                    core.AddMessage("second message");

                    Assert.True(TimeOf(core.Close) >= ShortestFullWait);
                }
                finally
                {
                    server.ReleaseHeldRequests();
                    core.Close();
                }
            }
        }

        [Fact]
        public async Task CloseWaitsForAMessageQueuedWhileAFlushWasWaiting()
        {
            using (var server = new FakeLogService())
            {
                AWSLoggerCore core = await CreateCoreWithStreamSetUpAsync(server);
                try
                {
                    server.Hold(PutLogEvents);
                    core.AddMessage("first message");
                    Task flushOfFirstMessage = Task.Run(core.Flush);
                    // The flush makes the logger send at once, so the flush is waiting when the request arrives
                    await server.WaitForArrivalAsync(PutLogEvents, RequestsUntilFirstMessageIsBeingSent);
                    core.AddMessage("second message");
                    await flushOfFirstMessage;

                    Assert.True(TimeOf(core.Close) >= ShortestFullWait);
                }
                finally
                {
                    server.ReleaseHeldRequests();
                    core.Close();
                }
            }
        }

        [Fact]
        public async Task CloseWaitsWhenTheStreamWasSetUpAfterAFlushGaveUp()
        {
            using (var server = new FakeLogService())
            {
                server.Hold(DescribeLogGroups);
                server.Delay(PutLogEvents, SlowAnswerDelay);
                AWSLoggerCore core = CreateCore(server);
                try
                {
                    core.AddMessage("first message");
                    Assert.True(TimeOf(core.Flush) >= ShortestFullWait);

                    server.ReleaseHeldRequests();
                    // The logger only sends once it has finished setting up the stream
                    await server.WaitForArrivalAsync(PutLogEvents);
                    core.Close();

                    Assert.True(server.HasAnswered(PutLogEvents, "first message"));
                }
                finally
                {
                    server.ReleaseHeldRequests();
                    core.Close();
                }
            }
        }

        [Fact]
        public async Task CloseWaitsWhenAnEarlierBatchWasSentAfterAFlushGaveUp()
        {
            using (var server = new FakeLogService())
            {
                AWSLoggerCore core = await CreateCoreWithStreamSetUpAsync(server);
                try
                {
                    server.Hold(PutLogEvents);
                    core.AddMessage("first message");
                    await server.WaitForArrivalAsync(PutLogEvents, RequestsUntilFirstMessageIsBeingSent);
                    core.AddMessage("second message");
                    Assert.True(TimeOf(core.Flush) >= ShortestFullWait);

                    server.Delay(PutLogEvents, SlowAnswerDelay);
                    server.ReleaseHeldRequests();
                    // The logger only sends the second message once it has handled the answer for the first
                    await server.WaitForArrivalAsync(PutLogEvents, RequestsUntilFirstMessageIsBeingSent + 1);
                    core.Close();

                    Assert.True(server.HasAnswered(PutLogEvents, "second message"));
                }
                finally
                {
                    server.ReleaseHeldRequests();
                    core.Close();
                }
            }
        }

        [Fact]
        public async Task FlushDoesNotWaitWhileStreamSetupKeepsFailing()
        {
            using (var server = new FakeLogService())
            {
                server.Reject(DescribeLogGroups);
                AWSLoggerCore core = CreateCore(server);
                try
                {
                    await server.WaitForArrivalAsync(DescribeLogGroups, SetupAttemptsThatProveOneFailed);
                    core.AddMessage("first message");

                    Assert.True(TimeOf(core.Flush) <= LongestImmediateReturn);
                    Assert.True(TimeOf(core.Close) <= LongestImmediateReturn);
                }
                finally
                {
                    core.Close();
                }
            }
        }

        [Fact]
        public async Task FlushWaitsOnceAFailingStreamSetupSucceeds()
        {
            using (var server = new FakeLogService())
            {
                server.Reject(DescribeLogGroups);
                AWSLoggerCore core = CreateCore(server);
                try
                {
                    await server.WaitForArrivalAsync(DescribeLogGroups, SetupAttemptsThatProveOneFailed);
                    server.Answer(DescribeLogGroups);
                    // The logger sends this message by itself, which shows it has finished setting up the stream
                    core.AddMessage("first message");
                    await server.WaitForAnswerAsync(PutLogEvents);

                    server.Delay(PutLogEvents, SlowAnswerDelay);
                    core.AddMessage("second message");
                    core.Flush();

                    Assert.True(server.HasAnswered(PutLogEvents, "second message"));
                }
                finally
                {
                    core.Close();
                }
            }
        }

        [Fact]
        public async Task FlushDoesNotWaitWhenStreamSetupHasNotAnsweredForAFlushTimeout()
        {
            using (var server = new FakeLogService())
            {
                server.Hold(DescribeLogGroups);
                AWSLoggerCore core = CreateCore(server);
                try
                {
                    await server.WaitForArrivalAsync(DescribeLogGroups);
                    await Task.Delay(FlushTimeout);
                    core.AddMessage("first message");

                    Assert.True(TimeOf(core.Flush) <= LongestImmediateReturn);
                }
                finally
                {
                    server.ReleaseHeldRequests();
                    core.Close();
                }
            }
        }

        [Fact]
        public async Task FlushRightAfterStartWaitsOnlyForTheRestOfTheTimeout()
        {
            using (var server = new FakeLogService())
            {
                server.Hold(DescribeLogGroups);
                AWSLoggerCore core = CreateCore(server);
                try
                {
                    await server.WaitForArrivalAsync(DescribeLogGroups);
                    await Task.Delay(TimeSpan.FromSeconds(1));
                    core.AddMessage("first message");

                    Assert.True(TimeOf(core.Flush) < ShortestFullWait);
                }
                finally
                {
                    server.ReleaseHeldRequests();
                    core.Close();
                }
            }
        }

        [Fact]
        public async Task ABatchThatTheServiceRejectsIsDroppedAndNotSentAgain()
        {
            using (var server = new FakeLogService())
            {
                AWSLoggerCore core = await CreateCoreWithStreamSetUpAsync(server);
                try
                {
                    var alerts = new ConcurrentQueue<Exception>();
                    core.LogLibraryAlert += (sender, e) => alerts.Enqueue(e.Exception);

                    server.Reject(PutLogEvents);
                    core.AddMessage("rejected message");
                    // The logger raises the alert after it has handled the failure, so the batch is gone or kept by then
                    await WaitUntilAsync(() => !alerts.IsEmpty, "The logger did not report the rejected batch");
                    server.Answer(PutLogEvents);

                    core.AddMessage("later message");
                    core.Flush();

                    Assert.True(server.HasAnswered(PutLogEvents, "later message"));
                    Assert.False(server.HasAnswered(PutLogEvents, "rejected message"));
                    Assert.Contains(alerts, exception => exception.Message.Contains("dropped"));
                }
                finally
                {
                    core.Close();
                }
            }
        }

        [Fact]
        public async Task EventsMoreThan24HoursOlderThanTheNewestEventAreDroppedBeforeSending()
        {
            using (var server = new FakeLogService())
            {
                AWSLoggerCore core = await CreateCoreWithStreamSetUpAsync(server);
                try
                {
                    DateTime now = DateTime.UtcNow;
                    // AddMessage always stamps the current time, so the older events are put in the queue directly
                    EnqueueEvent(core, "too old message", now.AddHours(-25));
                    EnqueueEvent(core, "old but in range message", now.AddHours(-23));
                    core.AddMessage("newest message");
                    core.Flush();

                    Assert.True(server.HasAnswered(PutLogEvents, "newest message"));
                    Assert.True(server.HasAnswered(PutLogEvents, "old but in range message"));
                    Assert.False(server.HasArrived(PutLogEvents, "too old message"));
                }
                finally
                {
                    core.Close();
                }
            }
        }

        [Fact]
        public async Task RequestsAreSignedForTheRegionWhenAServiceUrlIsSet()
        {
            using (var server = new FakeLogService())
            {
                AWSLoggerCore core = CreateCore(server, config => config.Region = "eu-west-1");
                try
                {
                    await server.WaitForArrivalAsync(DescribeLogGroups);

                    // The header looks like "AWS4-HMAC-SHA256 Credential=<key>/<date>/<region>/logs/aws4_request, ..."
                    Assert.Contains("/eu-west-1/logs/aws4_request", server.FirstAuthorizationHeaderOf(DescribeLogGroups));
                }
                finally
                {
                    core.Close();
                }
            }
        }

        [Fact]
        public async Task AuthenticationRegionOverridesTheRegionWhenAServiceUrlIsSet()
        {
            using (var server = new FakeLogService())
            {
                AWSLoggerCore core = CreateCore(server, config =>
                {
                    config.Region = "eu-west-1";
                    config.AuthenticationRegion = "ap-southeast-2";
                });
                try
                {
                    await server.WaitForArrivalAsync(DescribeLogGroups);

                    Assert.Contains("/ap-southeast-2/logs/aws4_request", server.FirstAuthorizationHeaderOf(DescribeLogGroups));
                }
                finally
                {
                    core.Close();
                }
            }
        }

        private static AWSLoggerCore CreateCore(FakeLogService server, Action<AWSLoggerConfig> configure = null)
        {
            var config = new AWSLoggerConfig(LogGroup)
            {
                ServiceUrl = server.Url,
                Region = "us-west-2",
                Credentials = new BasicAWSCredentials("test-access-key", "test-secret-key"),
                LogStreamName = "FlushTestStream",
                FlushTimeout = FlushTimeout,
                BatchPushInterval = TimeSpan.FromSeconds(1),
                LibraryLogFileName = string.Empty,
            };
            configure?.Invoke(config);
            return new AWSLoggerCore(config, "unit");
        }

        private static void EnqueueEvent(AWSLoggerCore core, string message, DateTime timestamp)
        {
            FieldInfo queueField = typeof(AWSLoggerCore).GetField("_pendingMessageQueue", BindingFlags.Instance | BindingFlags.NonPublic);
            Assert.NotNull(queueField);
            var queue = (ConcurrentQueue<InputLogEvent>)queueField.GetValue(core);
            queue.Enqueue(new InputLogEvent { Timestamp = timestamp, Message = message });
        }

        private static async Task WaitUntilAsync(Func<bool> condition, string failureMessage)
        {
            Stopwatch stopwatch = Stopwatch.StartNew();
            while (!condition())
            {
                Assert.True(stopwatch.Elapsed < TestStepTimeout, failureMessage);
                await Task.Delay(20);
            }
        }

        private static async Task<AWSLoggerCore> CreateCoreWithStreamSetUpAsync(FakeLogService server)
        {
            AWSLoggerCore core = CreateCore(server);
            core.AddMessage("message that proves the stream is set up");
            await server.WaitForAnswerAsync(PutLogEvents);
            // Returns once the logger has handled that answer
            Assert.True(TimeOf(core.Flush) < ShortestFullWait);
            return core;
        }

        private static TimeSpan TimeOf(Action action)
        {
            Stopwatch stopwatch = Stopwatch.StartNew();
            action();
            return stopwatch.Elapsed;
        }

        // A local stand-in for CloudWatch Logs that can answer, hold, delay or reject each operation
        private sealed class FakeLogService : IDisposable
        {
            private readonly HttpListener _listener = new HttpListener();
            private readonly ConcurrentDictionary<string, Func<Task<bool>>> _behaviors = new ConcurrentDictionary<string, Func<Task<bool>>>();
            private readonly ConcurrentQueue<(string Operation, string Body)> _arrivedRequests = new ConcurrentQueue<(string Operation, string Body)>();
            private readonly ConcurrentQueue<(string Operation, string Body)> _answeredRequests = new ConcurrentQueue<(string Operation, string Body)>();
            private readonly ConcurrentQueue<(string Operation, string Authorization)> _authorizationHeaders = new ConcurrentQueue<(string Operation, string Authorization)>();
            private readonly TaskCompletionSource<bool> _heldRequestsReleased = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

            public FakeLogService()
            {
                Url = $"http://localhost:{FindFreePort()}/";
                _listener.Prefixes.Add(Url);
                _listener.Start();
                _ = Task.Run(AcceptRequestsAsync);
            }

            public string Url { get; }

            public bool HasAnswered(string operation, string textInRequestBody) =>
                _answeredRequests.Any(request => request.Operation == operation && request.Body.Contains(textInRequestBody));

            // True when a request for the operation arrived, whether the server answered it or rejected it
            public bool HasArrived(string operation, string textInRequestBody) =>
                _arrivedRequests.Any(request => request.Operation == operation && request.Body.Contains(textInRequestBody));

            public string FirstAuthorizationHeaderOf(string operation) =>
                _authorizationHeaders.FirstOrDefault(header => header.Operation == operation).Authorization;

            public void Answer(string operation) => _behaviors[operation] = () => Task.FromResult(true);

            public void Reject(string operation) => _behaviors[operation] = () => Task.FromResult(false);

            public void Delay(string operation, TimeSpan delay) => _behaviors[operation] = async () =>
            {
                await Task.Delay(delay);
                return true;
            };

            // Requests for the operation get no answer until ReleaseHeldRequests is called
            public void Hold(string operation) => _behaviors[operation] = async () =>
            {
                await _heldRequestsReleased.Task;
                return true;
            };

            // Held requests are answered, and so is every later request for a held operation
            public void ReleaseHeldRequests() => _heldRequestsReleased.TrySetResult(true);

            public Task WaitForArrivalAsync(string operation, int requestCount = 1) => WaitForRequestsAsync(_arrivedRequests, operation, requestCount);

            public Task WaitForAnswerAsync(string operation) => WaitForRequestsAsync(_answeredRequests, operation, requestCount: 1);

            public void Dispose()
            {
                ReleaseHeldRequests();
                _listener.Close();
            }

            private static async Task WaitForRequestsAsync(ConcurrentQueue<(string Operation, string Body)> requests, string operation, int requestCount)
            {
                Stopwatch stopwatch = Stopwatch.StartNew();
                while (requests.Count(request => request.Operation == operation) < requestCount)
                {
                    Assert.True(stopwatch.Elapsed < TestStepTimeout, $"The test server saw fewer than {requestCount} {operation} requests");
                    await Task.Delay(20);
                }
            }

            private async Task AcceptRequestsAsync()
            {
                while (_listener.IsListening)
                {
                    HttpListenerContext context;
                    try
                    {
                        context = await _listener.GetContextAsync();
                    }
                    catch (Exception exception) when (exception is HttpListenerException || exception is ObjectDisposedException)
                    {
                        return;
                    }
                    _ = Task.Run(() => RespondAsync(context));
                }
            }

            private async Task RespondAsync(HttpListenerContext context)
            {
                try
                {
                    // The header looks like "Logs_20140328.PutLogEvents"
                    string operation = (context.Request.Headers["X-Amz-Target"] ?? string.Empty).Split('.').Last();
                    string body;
                    using (var reader = new StreamReader(context.Request.InputStream, Encoding.UTF8))
                    {
                        body = await reader.ReadToEndAsync();
                    }
                    _authorizationHeaders.Enqueue((operation, context.Request.Headers["Authorization"] ?? string.Empty));
                    _arrivedRequests.Enqueue((operation, body));

                    bool isAccepted = !_behaviors.TryGetValue(operation, out Func<Task<bool>> behavior) || await behavior();

                    string responseBody;
                    if (!isAccepted)
                    {
                        context.Response.StatusCode = 400;
                        context.Response.Headers["x-amzn-ErrorType"] = "InvalidParameterException";
                        responseBody = "{\"__type\":\"InvalidParameterException\",\"message\":\"Rejected by the test server\"}";
                    }
                    else if (operation == DescribeLogGroups)
                    {
                        responseBody = $"{{\"logGroups\":[{{\"logGroupName\":\"{LogGroup}\"}}]}}";
                    }
                    else
                    {
                        responseBody = "{}";
                    }

                    // Recorded before the answer is written, so a test never sees the logger react to an unrecorded answer
                    if (isAccepted)
                    {
                        _answeredRequests.Enqueue((operation, body));
                    }
                    byte[] responseBytes = Encoding.UTF8.GetBytes(responseBody);
                    context.Response.ContentType = "application/x-amz-json-1.1";
                    context.Response.ContentLength64 = responseBytes.Length;
                    await context.Response.OutputStream.WriteAsync(responseBytes, 0, responseBytes.Length);
                    context.Response.Close();
                }
                catch (Exception exception) when (exception is HttpListenerException || exception is ObjectDisposedException || exception is IOException)
                {
                    // The logger gave up on the request or the test has ended
                }
            }

            private static int FindFreePort()
            {
                var portFinder = new TcpListener(IPAddress.Loopback, 0);
                portFinder.Start();
                int port = ((IPEndPoint)portFinder.LocalEndpoint).Port;
                portFinder.Stop();
                return port;
            }
        }
    }
}
