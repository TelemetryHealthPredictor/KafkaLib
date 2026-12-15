using Confluent.Kafka;

namespace KafkaLib
{
    /// <summary>
    /// Everything one consumer needs. Each service fills one of these per consumer from its own appsettings,
    /// and passes it to <see cref="KafkaLibServiceCollectionExtensions.AddKafkaConsumer{TMessage, THandler}"/>.
    /// </summary>
    public class KafkaConsumerSettings
    {
        public string BootstrapServers { get; set; } = string.Empty;

        public string Topic { get; set; } = string.Empty;

        /// <summary>Each consumer needs its own group, or the consumers split the topic's partitions between them.</summary>
        public string GroupId { get; set; } = string.Empty;

        /// <summary>Where to start when the group has no committed offset.</summary>
        public AutoOffsetReset AutoOffsetReset { get; set; } = AutoOffsetReset.Latest;

        public OffsetMode OffsetMode { get; set; }

        /// <summary>How long to wait before consuming again after a non-fatal Kafka error.</summary>
        public TimeSpan RetryDelay { get; set; } = TimeSpan.FromSeconds(2);

        /// <exception cref="ArgumentException">A setting is missing or out of range.</exception>
        internal void Validate()
        {
            List<string> problems = [];

            if (string.IsNullOrWhiteSpace(BootstrapServers))
            {
                problems.Add($"{nameof(BootstrapServers)} is required.");
            }

            if (string.IsNullOrWhiteSpace(Topic))
            {
                problems.Add($"{nameof(Topic)} is required.");
            }

            if (string.IsNullOrWhiteSpace(GroupId))
            {
                problems.Add($"{nameof(GroupId)} is required.");
            }

            if (!Enum.IsDefined(AutoOffsetReset))
            {
                problems.Add($"{nameof(AutoOffsetReset)} '{AutoOffsetReset}' is not a valid value.");
            }

            if (!Enum.IsDefined(OffsetMode))
            {
                problems.Add($"{nameof(OffsetMode)} is required (one of: {string.Join(", ", Enum.GetNames<OffsetMode>())}).");
            }

            if (RetryDelay <= TimeSpan.Zero)
            {
                problems.Add($"{nameof(RetryDelay)} must be positive.");
            }

            if (problems.Count > 0)
            {
                string topic = string.IsNullOrWhiteSpace(Topic) ? "(no topic)" : Topic;

                throw new ArgumentException($"Invalid Kafka consumer settings for {topic}: {string.Join(" ", problems)}");
            }
        }
    }
}
