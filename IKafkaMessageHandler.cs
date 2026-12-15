namespace KafkaLib
{
    /// <summary>
    /// What a service does with the messages of one consumer. One instance per consumer, called from a single thread.
    /// </summary>
    /// <typeparam name="TMessage">The type every message on the consumer's topic is deserialized to.</typeparam>
    public interface IKafkaMessageHandler<in TMessage>
    {
        /// <summary>
        /// Handles one message. An exception that escapes this method stops the application.
        /// Messages that aren't valid JSON for <typeparamref name="TMessage"/> never get here; empty ones do,
        /// because only the service knows what "empty" means for its message type.
        /// </summary>
        /// <param name="markWritten">
        /// Stores this message's offset. Only matters in <see cref="OffsetMode.AfterWrite"/>; in the other modes it does nothing.
        /// Storing an offset also covers every earlier message of the same partition, so call it only once
        /// every earlier message is written too.
        /// </param>
        Task HandleAsync(TMessage message, Action markWritten, CancellationToken ct);

        /// <summary>
        /// Called once, after the consume loop has stopped (normally or after an error), and before the consumer closes,
        /// so a final <c>markWritten</c> call is still committed. <paramref name="ct"/> is a fresh token, not the stopping token.
        /// </summary>
        Task StopAsync(CancellationToken ct);
    }
}
