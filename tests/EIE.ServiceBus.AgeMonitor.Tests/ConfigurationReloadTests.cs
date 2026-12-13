using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using EIE.ServiceBus.AgeMonitor.Abstractions;
using EIE.ServiceBus.AgeMonitor.Configuration;
using EIE.ServiceBus.AgeMonitor.Domain;

namespace EIE.ServiceBus.AgeMonitor.Tests;

/// <summary>
/// Spec FR-030/FR-033: runtime configuration follows a reload without a restart, and a
/// bad edit keeps the last good value. Uses the same registration as Program.cs, because
/// the defect these guard against was in the registration.
/// </summary>
public sealed class ConfigurationReloadTests : IDisposable
{
    private const string Sev2Key = "asbmon:threshold:entity:orders:sev2";
    private const string Sev1Key = "asbmon:threshold:entity:orders:sev1";
    private const string DepthKey = "asbmon:scan:maxPeekScanDepth";
    private const string ClassKey = "asbmon:class:entity:orders";
    private const string LeaseDurationKey = "asbmon:lease:durationSeconds";
    private const string LeaseRenewKey = "asbmon:lease:renewSeconds";

    private static readonly EntityDescriptor Orders = new(
        "orders", EntityKind.Queue, EntityRole.Terminal, null, false, 10, TimeSpan.Zero);

    private readonly IConfigurationRoot _configuration;
    private readonly ServiceProvider _services;

    public ConfigurationReloadTests()
    {
        _configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                [Sev2Key] = "120",
                [Sev1Key] = "240",
                [DepthKey] = "1000",
                [ClassKey] = "critical"
            })
            .Build();

        _services = BuildServices(_configuration);

        // Read once, so every test starts with a cached value that a reload must replace.
        AssertThresholds(120, 240);
        Assert.Equal(1000, Options.MaxPeekScanDepth);
        Assert.Equal(CriticalityClass.Critical, Options.EntityClasses["orders"]);
    }

    private MonitorOptions Options => _services.GetRequiredService<IOptionsMonitor<MonitorOptions>>().CurrentValue;

    public void Dispose() => _services.Dispose();

    [Fact(DisplayName = "TST-033c a changed threshold takes effect on reload without a restart")]
    public void Tst033c_ChangedThresholdTakesEffect()
    {
        Reload((Sev2Key, "600"), (Sev1Key, "1200"), (DepthKey, "2000"), (ClassKey, "bulk"));

        AssertThresholds(600, 1200);
        Assert.Equal(2000, Options.MaxPeekScanDepth);
        Assert.Equal(CriticalityClass.Bulk, Options.EntityClasses["orders"]);
    }

    [Theory(DisplayName = "TST-033d an invalid threshold on reload keeps the last good value, not the default")]
    [InlineData("5", "240")]
    [InlineData("240", "120")]
    [InlineData("abc", "240")]
    [InlineData(null, "240")]
    public void Tst033d_InvalidThresholdKeepsLastGood(string? sev2, string? sev1)
    {
        Reload((Sev2Key, sev2), (Sev1Key, sev1));
        AssertThresholds(120, 240);

        // Still retained when a second reload finds the bad value uncorrected.
        Reload();
        AssertThresholds(120, 240);

        Reload((Sev2Key, "600"), (Sev1Key, "1200"));
        AssertThresholds(600, 1200);
    }

    [Theory(DisplayName = "TST-033e an invalid setting or class on reload keeps the last good value")]
    [InlineData("1")]
    [InlineData("abc")]
    public void Tst033e_InvalidSettingKeepsLastGood(string depth)
    {
        Reload((DepthKey, depth), (ClassKey, "nonsense"));

        Assert.Equal(1000, Options.MaxPeekScanDepth);
        Assert.Equal(CriticalityClass.Critical, Options.EntityClasses["orders"]);
    }

    [Fact(DisplayName = "TST-033f a removed key reverts to the default and is not revived by a later bad edit")]
    public void Tst033f_RemovedKeyRevertsToDefault()
    {
        Reload((Sev2Key, null), (Sev1Key, null), (DepthKey, null));
        AssertThresholds(300, 900);
        Assert.Equal(new MonitorOptions().MaxPeekScanDepth, Options.MaxPeekScanDepth);

        Reload((Sev2Key, "5"), (Sev1Key, "240"), (DepthKey, "1"));
        AssertThresholds(300, 900);
        Assert.Equal(new MonitorOptions().MaxPeekScanDepth, Options.MaxPeekScanDepth);
    }

    [Fact(DisplayName = "TST-033h every kind of rejected value is reported for ConfigRejected, naming its key")]
    public void Tst033h_RejectionsAreReported()
    {
        Assert.Empty(DrainRejections());

        Reload(
            (Sev2Key, "5"),
            (DepthKey, "1"),
            (ClassKey, "nonsense"),
            ("asbmon:tick:deadlineSeconds", "abc"),
            ("asbmon:clock:implausibleAgeSeconds", "-1"),
            ("asbmon:emit:rawMessageIdentifiers", "yes"),
            ("asbmon:threshold:default:sev2", "60"));

        Assert.Equal(
            [
                "class:entity:orders",
                "clock:implausibleAgeSeconds",
                "emit:rawMessageIdentifiers",
                "scan:maxPeekScanDepth",
                "threshold:default",
                "threshold:entity:orders",
                "tick:deadlineSeconds"
            ],
            DrainRejections().Select(r => r.Split(" rejected: ")[0]).Order(StringComparer.Ordinal));
    }

    [Fact(DisplayName = "TST-033i a bad value is reported once, and again only if corrected and reintroduced")]
    public void Tst033i_RejectionReportedOncePerOccurrence()
    {
        Reload((Sev2Key, "5"));
        Assert.Single(DrainRejections());

        Reload();
        Assert.Empty(DrainRejections());

        Reload((Sev2Key, "120"));
        Assert.Empty(DrainRejections());

        Reload((Sev2Key, "5"));
        Assert.Single(DrainRejections());
    }

    [Fact(DisplayName = "TST-033j a bad value corrected before it is drained is not reported")]
    public void Tst033j_CorrectedValueIsNotReported()
    {
        Reload((Sev2Key, "5"));
        Reload((Sev2Key, "120"));

        Assert.Empty(DrainRejections());
    }

    [Fact(DisplayName = "TST-033k conflicting settings are rejected as a group and the last good pair stays in force")]
    public void Tst033k_ConflictKeepsLastGoodPair()
    {
        Reload((LeaseDurationKey, "40"), (LeaseRenewKey, "15"));
        Assert.Equal((40, 15), Lease);

        // Each value is in range; only the combination is invalid.
        Reload((LeaseDurationKey, "45"), (LeaseRenewKey, "30"));
        Assert.Equal((40, 15), Lease);
        Assert.StartsWith(
            "lease:renewSeconds and lease:durationSeconds rejected: ",
            Assert.Single(DrainRejections()),
            StringComparison.Ordinal);

        // Unrelated edits still apply while the conflict remains, and it is not re-reported.
        Reload((DepthKey, "2000"));
        Assert.Equal((40, 15), Lease);
        Assert.Equal(2000, Options.MaxPeekScanDepth);
        Assert.Empty(DrainRejections());

        // A later unreadable value falls back to the pair in force, not the rejected 30.
        Reload((LeaseDurationKey, "60"), (LeaseRenewKey, "abc"));
        Assert.Equal((60, 15), Lease);

        Reload((LeaseRenewKey, "25"));
        Assert.Equal((60, 25), Lease);
    }

    [Theory(DisplayName = "TST-033l a conflict with no earlier good pair uses the compiled defaults")]
    [InlineData("tick:deadlineSeconds", "10", "tick:perEntityTimeoutSeconds", "30")]
    [InlineData("lease:durationSeconds", "15", "lease:renewSeconds", "30")]
    [InlineData("lease:durationSeconds", "30", null, null)]
    public void Tst033l_ConflictAtStartupUsesDefaults(string key1, string value1, string? key2, string? value2)
    {
        var values = new Dictionary<string, string?> { [$"asbmon:{key1}"] = value1 };
        if (key2 is not null)
        {
            values[$"asbmon:{key2}"] = value2;
        }

        using var services = BuildServices(new ConfigurationBuilder().AddInMemoryCollection(values).Build());
        var options = services.GetRequiredService<IOptionsMonitor<MonitorOptions>>().CurrentValue;
        var defaults = new MonitorOptions();

        Assert.Equal(defaults.TickDeadlineSeconds, options.TickDeadlineSeconds);
        Assert.Equal(defaults.PerEntityTimeoutSeconds, options.PerEntityTimeoutSeconds);
        Assert.Equal(defaults.LeaseDurationSeconds, options.LeaseDurationSeconds);
        Assert.Equal(defaults.LeaseRenewSeconds, options.LeaseRenewSeconds);
        Assert.Single(services.GetRequiredService<IThresholdProvider>().DrainRejections());
    }

    private (int Duration, int Renew) Lease => (Options.LeaseDurationSeconds, Options.LeaseRenewSeconds);

    private static ServiceProvider BuildServices(IConfiguration configuration) =>
        new ServiceCollection()
            .AddLogging()
            .AddSingleton(TimeProvider.System)
            .AddSingleton(configuration)
            .AddMonitorOptions()
            .AddSingleton<IThresholdProvider, ThresholdProvider>()
            .BuildServiceProvider();

    private IReadOnlyList<string> DrainRejections() =>
        _services.GetRequiredService<IThresholdProvider>().DrainRejections();

    private void Reload(params (string Key, string? Value)[] changes)
    {
        foreach (var (key, value) in changes)
        {
            _configuration[key] = value;
        }

        _configuration.Reload();
    }

    private void AssertThresholds(int sev2, int sev1)
    {
        var thresholds = _services.GetRequiredService<IThresholdProvider>().Resolve(Orders);
        Assert.Equal(new ThresholdSet(sev2, sev1, ThresholdSource.AppConfig), thresholds);
    }
}
