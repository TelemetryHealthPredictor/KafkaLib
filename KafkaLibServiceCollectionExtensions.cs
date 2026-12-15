using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace KafkaLib
{
    public static class KafkaLibServiceCollectionExtensions
    {
        /// <summary>
        /// Registers one consumer: a hosted service that reads <paramref name="settings"/>' topic and passes each message
        /// to its own <typeparamref name="THandler"/>. The handler is created from DI with
        /// <see cref="ActivatorUtilities"/>, so it doesn't need to be registered itself. Call once per consumer.
        /// </summary>
        /// <exception cref="ArgumentException">The settings are invalid.</exception>
        public static IServiceCollection AddKafkaConsumer<TMessage, THandler>(this IServiceCollection services, KafkaConsumerSettings settings)
            where TMessage : class
            where THandler : class, IKafkaMessageHandler<TMessage>
        {
            return services.AddKafkaConsumer<TMessage>(settings, provider => ActivatorUtilities.CreateInstance<THandler>(provider));
        }

        /// <summary>
        /// Registers one consumer whose handler is built by <paramref name="handlerFactory"/>,
        /// for a handler that needs values DI can't provide. Call once per consumer.
        /// </summary>
        /// <exception cref="ArgumentException">The settings are invalid.</exception>
        public static IServiceCollection AddKafkaConsumer<TMessage>(
            this IServiceCollection services,
            KafkaConsumerSettings settings,
            Func<IServiceProvider, IKafkaMessageHandler<TMessage>> handlerFactory)
            where TMessage : class
        {
            ArgumentNullException.ThrowIfNull(settings);
            ArgumentNullException.ThrowIfNull(handlerFactory);

            settings.Validate();

            // AddSingleton, not AddHostedService: AddHostedService skips a second registration of the same
            // service type, which would silently drop a second consumer of the same message type.
            services.AddSingleton<IHostedService>(provider => new KafkaConsumerService<TMessage>(
                settings,
                handlerFactory(provider),
                provider.GetRequiredService<IHostApplicationLifetime>(),
                provider.GetRequiredService<ILogger<KafkaConsumerService<TMessage>>>()));

            return services;
        }
    }
}
