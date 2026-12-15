namespace KafkaLib
{
    /// <summary>
    /// When a consumer's offsets are saved in Kafka. Decides where the consumer continues after a restart.
    /// </summary>
    public enum OffsetMode
    {
        // 0 is left out on purpose, so a setting that was never filled in fails validation.

        /// <summary>
        /// Each offset is stored as soon as its message is consumed, before the handler has finished with it.
        /// A crash can lose messages that were consumed but not yet handled.
        /// </summary>
        OnConsume = 1,

        /// <summary>
        /// An offset is stored only when the handler calls the message's <c>markWritten</c> callback.
        /// After a crash, everything after the last marked message is delivered again.
        /// </summary>
        AfterWrite = 2,

        /// <summary>
        /// Nothing is ever committed, so the group never has a saved position and every start
        /// uses <see cref="KafkaConsumerSettings.AutoOffsetReset"/>. For real-time services.
        /// </summary>
        NeverCommit = 3
    }
}
