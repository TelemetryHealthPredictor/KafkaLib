using System.Text.Json;
using Confluent.Kafka;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace KafkaLib
{
    /// <summary>
    /// The consume loop of one consumer: consume, deserialize to <typeparamref name="TMessage"/>, hand to the handler,
    /// store offsets per <see cref="OffsetMode"/>. A fatal Kafka error or a handler exception stops the application.
    /// </summary>
    internal sealed class KafkaConsumerService<TMessage> : BackgroundService
        where TMessage : class
    {
        private static readonly Action _noOp = () => { };

        private readonly KafkaConsumerSettings _settings;
        private readonly IKafkaMessageHandler<TMessage> _handler;
        private readonly IHostApplicationLifetime _lifetime;
        private readonly ILogger _logger;

        public KafkaConsumerService(
            KafkaConsumerSettings settings,
            IKafkaMessageHandler<TMessage> handler,
            IHostApplicationLifetime lifetime,
            ILogger<KafkaConsumerService<TMessage>> logger)
        {
            _settings = settings;
            _handler = handler;
            _lifetime = lifetime;
            _logger = logger;
        }

        protected override Task ExecuteAsync(CancellationToken stoppingToken)
        {
            // Consume() blocks its thread, so the loop gets its own instead of blocking host startup
            return Task.Run(() => RunAsync(stoppingToken), stoppingToken);
        }

        private async Task RunAsync(CancellationToken ct)
        {
            using IConsumer<string, string> consumer = new ConsumerBuilder<string, string>(BuildConsumerConfig()).Build();

            try
            {
                consumer.Subscribe(_settings.Topic);

                _logger.LogInformation(
                    "Consuming {Topic} as group {GroupId} ({OffsetMode}, reset {AutoOffsetReset})",
                    _settings.Topic, _settings.GroupId, _settings.OffsetMode, _settings.AutoOffsetReset);

                while (!ct.IsCancellationRequested)
                {
                    ConsumeResult<string, string>? result;

                    try
                    {
                        result = consumer.Consume(ct);
                    }
                    catch (ConsumeException ex) when (!ex.Error.IsFatal)
                    {
                        _logger.LogWarning(ex, "Kafka consume error on {Topic}: {Reason}", _settings.Topic, ex.Error.Reason);
                        await Task.Delay(_settings.RetryDelay, ct);
                        continue;
                    }

                    // Skipped messages never store their own offset. In AfterWrite mode that would also mark the
                    // handler's pending, unwritten messages as written. Their offset moves on with the next markWritten.
                    if (result?.Message?.Value is not string json)
                    {
                        continue;
                    }

                    TMessage? message;

                    try
                    {
                        message = JsonSerializer.Deserialize<TMessage>(json);
                    }
                    catch (JsonException ex)
                    {
                        _logger.LogWarning(ex, "Skipping malformed message at {Position}", result.TopicPartitionOffset);
                        continue;
                    }

                    if (message is null)
                    {
                        _logger.LogWarning("Skipping null message at {Position}", result.TopicPartitionOffset);
                        continue;
                    }

                    Action markWritten = _settings.OffsetMode == OffsetMode.AfterWrite
                        ? () => consumer.StoreOffset(result)
                        : _noOp;

                    await _handler.HandleAsync(message, markWritten, ct);
                }
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                // Normal shutdown
            }
            catch (Exception ex)
            {
                // Fatal Kafka errors and handler exceptions end up here
                StopApplication(ex, "The consume loop failed");
            }
            finally
            {
                await StopHandlerAsync();

                try
                {
                    // Commits the stored offsets (unless NeverCommit) and leaves the group
                    consumer.Close();
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Closing the Kafka consumer on {Topic} failed.", _settings.Topic);
                }
            }
        }

        private ConsumerConfig BuildConsumerConfig()
        {
            ConsumerConfig config = new()
            {
                BootstrapServers = _settings.BootstrapServers,
                GroupId = _settings.GroupId,
                AutoOffsetReset = _settings.AutoOffsetReset
            };

            switch (_settings.OffsetMode)
            {
                case OffsetMode.OnConsume:
                    config.EnableAutoCommit = true;
                    config.EnableAutoOffsetStore = true;
                    break;

                case OffsetMode.AfterWrite:
                    // Committed in the background, but only offsets stored through markWritten
                    config.EnableAutoCommit = true;
                    config.EnableAutoOffsetStore = false;
                    break;

                case OffsetMode.NeverCommit:
                    config.EnableAutoCommit = false;
                    config.EnableAutoOffsetStore = false;
                    break;

                default:
                    throw new InvalidOperationException($"Unknown {nameof(OffsetMode)} {_settings.OffsetMode}.");
            }

            return config;
        }

        private async Task StopHandlerAsync()
        {
            try
            {
                // A fresh token: the stopping token is already cancelled by now, and passing it would make
                // the handler's final flush give up at once. The host's ShutdownTimeout still bounds the wait.
                await _handler.StopAsync(CancellationToken.None);
            }
            catch (Exception ex)
            {
                StopApplication(ex, "Stopping the handler failed");
            }
        }

        private void StopApplication(Exception ex, string what)
        {
            _logger.LogCritical(ex, "{What} on {Topic}; stopping the application.", what, _settings.Topic);
            Environment.ExitCode = 1;
            _lifetime.StopApplication();
        }
    }
}
