using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace EIE.ServiceBus.AgeMonitor.Configuration;

public static class MonitorOptionsServiceCollectionExtensions
{
    /// <summary>
    /// Registers the runtime configuration (spec §7.2) so that it follows App
    /// Configuration reloads without a restart (FR-030).
    /// </summary>
    public static IServiceCollection AddMonitorOptions(this IServiceCollection services)
    {
        services.AddSingleton<IConfigurationHealth, ConfigurationHealth>();

        // Singleton, because it remembers the last accepted values across reloads (FR-033).
        services.AddSingleton<IConfigureOptions<MonitorOptions>, MonitorOptionsConfigurator>();

        // Without a change token source IOptionsMonitor caches its first value forever:
        // the sentinel refresh updates IConfiguration but never reaches MonitorOptions.
        services.AddSingleton<IOptionsChangeTokenSource<MonitorOptions>>(sp =>
            new ConfigurationChangeTokenSource<MonitorOptions>(sp.GetRequiredService<IConfiguration>()));

        services.AddOptions<MonitorOptions>();
        return services;
    }
}
