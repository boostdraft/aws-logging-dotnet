using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Net.Sockets;
using System.Reflection;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Amazon.CloudWatchLogs;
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
        // The client gives up on a request after this long, which the logger sees as a timed-out send
        private static readonly TimeSpan ClientTimeout = TimeSpan.FromMilliseconds(500);
        // Must equal MAX_CONSECUTIVE_SEND_TIMEOUTS in AWSLoggerCore
        private const int MaxConsecutiveSendTimeouts = 3;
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
        public async Task ABatchThatTimesOutAtTheClientIsSentAtMostThreeTimesThenDroppedAndReported()
        {
            using (var server = new FakeLogService())
            {
                AWSLoggerCore core = await CreateCoreWithStreamSetUpAsync(server, config =>
                    config.PreconfiguredServiceClient = CreateClientWithShortTimeout(server));
                try
                {
                    var alerts = new ConcurrentQueue<Exception>();
                    core.LogLibraryAlert += (sender, e) => alerts.Enqueue(e.Exception);

                    server.Hold(PutLogEvents);
                    core.AddMessage("timed out message");
                    await WaitUntilAsync(() => alerts.Any(exception => exception.Message.Contains("dropped")),
                        "The logger did not report the dropped batch");
                    // Long enough for more requests to arrive if the logger kept sending the batch
                    await Task.Delay(ClientTimeout * 4);

                    // How the SDK reports a timeout decides whether the batch is dropped after one send or after three
                    Assert.InRange(server.CountArrived(PutLogEvents, "timed out message"), 1, MaxConsecutiveSendTimeouts);
                    Assert.Single(alerts, exception => exception.Message.Contains("dropped"));
                }
                finally
                {
                    server.ReleaseHeldRequests();
                    core.Close();
                }
            }
        }

        [Fact]
        public async Task ABatchWhoseSendIsCanceledByTheClientIsSentThreeTimesThenDroppedAndReported()
        {
            using (var server = new FakeLogService())
            {
                var handler = new CancelingPutLogEventsHandler();
                AWSLoggerCore core = await CreateCoreWithStreamSetUpAsync(server, config =>
                    config.PreconfiguredServiceClient = CreateClientWith(server, handler));
                try
                {
                    var alerts = new ConcurrentQueue<Exception>();
                    core.LogLibraryAlert += (sender, e) => alerts.Enqueue(e.Exception);

                    handler.CancelNextSends(int.MaxValue);
                    core.AddMessage("canceled message");
                    await WaitUntilAsync(() => alerts.Any(exception => exception.Message.Contains("dropped")),
                        "The logger did not report the dropped batch");
                    // Long enough for more requests to arrive if the logger kept sending the batch
                    await Task.Delay(TimeSpan.FromSeconds(2));

                    Assert.Equal(MaxConsecutiveSendTimeouts, handler.CountSent("canceled message"));
                    Assert.Single(alerts, exception => exception.Message.Contains("dropped"));
                }
                finally
                {
                    core.Close();
                }
            }
        }

        [Fact]
        public async Task TheCountOfCanceledSendsStartsAgainAfterASuccessfulSend()
        {
            using (var server = new FakeLogService())
            {
                var handler = new CancelingPutLogEventsHandler();
                AWSLoggerCore core = await CreateCoreWithStreamSetUpAsync(server, config =>
                    config.PreconfiguredServiceClient = CreateClientWith(server, handler));
                try
                {
                    var alerts = new ConcurrentQueue<Exception>();
                    core.LogLibraryAlert += (sender, e) => alerts.Enqueue(e.Exception);

                    // Two canceled sends and then a good one, twice: no batch is canceled three times in a row.
                    // Four canceled sends in all, so without the reset the second round would drop its batch.
                    for (int round = 0; round < 2; round++)
                    {
                        string message = $"message of round {round}";
                        handler.CancelNextSends(MaxConsecutiveSendTimeouts - 1);
                        core.AddMessage(message);
                        await WaitUntilAsync(() => server.HasAnswered(PutLogEvents, message), "The batch was not sent after the cancellations");
                        Assert.Equal(MaxConsecutiveSendTimeouts, handler.CountSent(message));
                    }

                    Assert.DoesNotContain(alerts, exception => exception.Message.Contains("dropped"));
                }
                finally
                {
                    core.Close();
                }
            }
        }

        [Fact]
        public async Task AnEventWaitingForTheBatchToBeSentIsNotLostWhenSendingTheBatchFails()
        {
            using (var server = new FakeLogService())
            {
                // Small enough that the second message does not fit in the batch of the first (each takes 44 bytes)
                AWSLoggerCore core = await CreateCoreWithStreamSetUpAsync(server, config => config.BatchSizeInBytes = 60);
                try
                {
                    var alerts = new ConcurrentQueue<Exception>();
                    core.LogLibraryAlert += (sender, e) => alerts.Enqueue(e.Exception);

                    server.Reject(PutLogEvents);
                    // Both are queued before the logger looks at the queue, so it has to send the first to make room
                    EnqueueEvent(core, "first of two messages", DateTime.UtcNow);
                    EnqueueEvent(core, "second of two messages", DateTime.UtcNow);
                    await WaitUntilAsync(() => alerts.Any(exception => exception.Message.Contains("dropped")),
                        "The logger did not report the rejected batch");
                    server.Answer(PutLogEvents);

                    core.Flush();

                    Assert.True(server.HasAnswered(PutLogEvents, "second of two messages"));
                    Assert.False(server.HasAnswered(PutLogEvents, "first of two messages"));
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

        // The SDK must not retry by itself, so that every request the server sees is one send of the logger
        private static IAmazonCloudWatchLogs CreateClientWithShortTimeout(FakeLogService server) =>
            new AmazonCloudWatchLogsClient(new BasicAWSCredentials("test-access-key", "test-secret-key"), new AmazonCloudWatchLogsConfig
            {
                ServiceURL = server.Url,
                UseHttp = true,
                AuthenticationRegion = "us-west-2",
                Timeout = ClientTimeout,
                MaxErrorRetry = 0,
            });

        private static IAmazonCloudWatchLogs CreateClientWith(FakeLogService server, HttpMessageHandler handler) =>
            new AmazonCloudWatchLogsClient(new BasicAWSCredentials("test-access-key", "test-secret-key"), new AmazonCloudWatchLogsConfig
            {
                ServiceURL = server.Url,
                UseHttp = true,
                AuthenticationRegion = "us-west-2",
                MaxErrorRetry = 0,
                HttpClientFactory = new HandlerHttpClientFactory(handler),
            });

        private sealed class HandlerHttpClientFactory : Amazon.Runtime.HttpClientFactory
        {
            private readonly HttpMessageHandler _handler;

            public HandlerHttpClientFactory(HttpMessageHandler handler) => _handler = handler;

            public override HttpClient CreateHttpClient(IClientConfig clientConfig) => new HttpClient(_handler, disposeHandler: false);

            public override bool UseSDKHttpClientCaching(IClientConfig clientConfig) => false;
        }

        // Stands in for an HTTP stack that ends a send with an OperationCanceledException the logger did not ask for
        private sealed class CancelingPutLogEventsHandler : DelegatingHandler
        {
            private readonly ConcurrentQueue<string> _putLogEventsBodies = new ConcurrentQueue<string>();

            public CancelingPutLogEventsHandler() : base(new HttpClientHandler())
            {
            }

            private int _sendsToCancel;

            public void CancelNextSends(int count) => Volatile.Write(ref _sendsToCancel, count);

            public int CountSent(string textInRequestBody) => _putLogEventsBodies.Count(body => body.Contains(textInRequestBody));

            protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
            {
                bool isPutLogEvents = request.Headers.TryGetValues("X-Amz-Target", out var targets) && targets.Any(target => target.EndsWith("." + PutLogEvents));
                if (isPutLogEvents)
                {
                    _putLogEventsBodies.Enqueue(await request.Content.ReadAsStringAsync());
                    if (Interlocked.Decrement(ref _sendsToCancel) >= 0)
                    {
                        throw new OperationCanceledException("Canceled by the test handler");
                    }
                }
                return await base.SendAsync(request, cancellationToken);
            }
        }

        private static async Task<AWSLoggerCore> CreateCoreWithStreamSetUpAsync(FakeLogService server, Action<AWSLoggerConfig> configure = null)
        {
            AWSLoggerCore core = CreateCore(server, configure);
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

            public int CountArrived(string operation, string textInRequestBody) =>
                _arrivedRequests.Count(request => request.Operation == operation && request.Body.Contains(textInRequestBody));

            public async Task WaitForArrivalsWithTextAsync(string operation, string textInRequestBody, int arrivalCount)
            {
                Stopwatch stopwatch = Stopwatch.StartNew();
                while (CountArrived(operation, textInRequestBody) < arrivalCount)
                {
                    Assert.True(stopwatch.Elapsed < TestStepTimeout, $"The test server saw fewer than {arrivalCount} {operation} requests with \"{textInRequestBody}\"");
                    await Task.Delay(20);
                }
            }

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
