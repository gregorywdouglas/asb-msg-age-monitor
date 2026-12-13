using System.Globalization;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using EIE.ServiceBus.AgeMonitor.Domain;

namespace EIE.ServiceBus.AgeMonitor.Configuration;

/// <summary>
/// Binds the <c>asbmon:*</c> keys from App Configuration onto <see cref="MonitorOptions"/>.
/// <para>
/// Spec FR-033/FR-034: every value is clamp-checked on bind. An out-of-range value is
/// rejected and the compiled or previously bound value is retained, rather than being
/// silently coerced — a fat-fingered threshold must fail loudly, because no redeploy
/// gate stands between the edit and production.
/// </para>
/// <para>
/// Every reload configures a new <see cref="MonitorOptions"/> that starts from the
/// compiled defaults, so this class remembers what it last accepted for each key. A key
/// that is present but invalid keeps that value; a key that was removed reverts to the
/// default.
/// </para>
/// </summary>
public sealed class MonitorOptionsConfigurator : IConfigureOptions<MonitorOptions>
{
    private const string Prefix = "asbmon:";

    private readonly IConfiguration _configuration;
    private readonly IConfigurationHealth _health;
    private readonly ILogger<MonitorOptionsConfigurator> _log;
    private readonly Lock _gate = new();

    private Accepted _previous = new();
    private Accepted _current = new();
    private readonly List<string> _rejections = [];

    // What the previous pass put in force; compiled defaults before the first one.
    private MonitorOptions _inForce = new();

    public MonitorOptionsConfigurator(
        IConfiguration configuration,
        IConfigurationHealth health,
        ILogger<MonitorOptionsConfigurator> log)
    {
        _configuration = configuration;
        _health = health;
        _log = log;
    }

    public void Configure(MonitorOptions options)
    {
        lock (_gate)
        {
            _previous = _current;
            _current = new Accepted();
            _rejections.Clear();
            ConfigureCore(options);
            _inForce = options;
            _health.ReportRejections(_rejections);
        }
    }

    private void ConfigureCore(MonitorOptions options)
    {
        var sawAnyKey = false;

        Bind("scan:maxPeekScanDepth", v => options.MaxPeekScanDepth = v, ref sawAnyKey);
        Bind("scan:peekBatchSize", v => options.PeekBatchSize = v, ref sawAnyKey);
        Bind("scan:resumePointMaxTicks", v => options.ResumePointMaxTicks = v, ref sawAnyKey);
        Bind("scan:coldStartTicks", v => options.ColdStartTicks = v, ref sawAnyKey);

        Bind("tick:maxConcurrentEntityScans", v => options.MaxConcurrentEntityScans = v, ref sawAnyKey);
        Bind("tick:deadlineSeconds", v => options.TickDeadlineSeconds = v, ref sawAnyKey);
        Bind("tick:perEntityTimeoutSeconds", v => options.PerEntityTimeoutSeconds = v, ref sawAnyKey);

        Bind("discovery:cacheTtlSeconds", v => options.DiscoveryCacheTtlSeconds = v, ref sawAnyKey);
        Bind("discovery:tombstoneTtlHours", v => options.TombstoneTtlHours = v, ref sawAnyKey);

        Bind("degradation:recoveryCleanTicks", v => options.RecoveryCleanTicks = v, ref sawAnyKey);
        Bind("degradation:throttleTicksToEscalate", v => options.ThrottleTicksToEscalate = v, ref sawAnyKey);

        Bind("corroboration:zeroCorroborationTicks", v => options.ZeroCorroborationTicks = v, ref sawAnyKey);
        Bind("corroboration:indeterminateTicksForAlert", v => options.IndeterminateTicksForAlert = v, ref sawAnyKey);
        Bind("stall:stalledTicksForAlert", v => options.StalledTicksForAlert = v, ref sawAnyKey);

        Bind("clock:skewToleranceSeconds", v => options.ClockSkewToleranceSeconds = v, ref sawAnyKey);
        Bind("clock:anomalyTicksForAlert", v => options.ClockAnomalyTicksForAlert = v, ref sawAnyKey);

        Bind("lease:durationSeconds", v => options.LeaseDurationSeconds = v, ref sawAnyKey);
        Bind("lease:renewSeconds", v => options.LeaseRenewSeconds = v, ref sawAnyKey);
        Bind("lease:releaseTimeoutSeconds", v => options.LeaseReleaseTimeoutSeconds = v, ref sawAnyKey);
        Bind("lease:splitBrainAlertMinutes", v => options.SplitBrainAlertMinutes = v, ref sawAnyKey);

        Bind("emit:retryCount", v => options.EmitRetryCount = v, ref sawAnyKey);
        Bind("emit:staleConfigMinutes", v => options.StaleConfigMinutes = v, ref sawAnyKey);
        Bind("maintenance:maxSuppressionHours", v => options.MaxSuppressionHours = v, ref sawAnyKey);

        BindUnclamped("clock:implausibleAgeSeconds", v => options.ImplausibleAgeSeconds = v, ref sawAnyKey);

        var rawIdentifiers = _configuration[$"{Prefix}emit:rawMessageIdentifiers"];
        if (bool.TryParse(rawIdentifiers, out var emitRaw))
        {
            options.EmitRawMessageIdentifiers = emitRaw;
            sawAnyKey = true;
        }
        else if (!string.IsNullOrWhiteSpace(rawIdentifiers))
        {
            // Not retained: false is the only safe reading of an unclear value (NFR-018).
            Reject("emit:rawMessageIdentifiers", $"'{rawIdentifiers}' is not true or false");
        }

        BindThresholds(options, ref sawAnyKey);
        BindClasses(options, ref sawAnyKey);

        RejectConflicts(options);

        if (sawAnyKey)
        {
            _health.ReportSuccess();
        }
        else
        {
            // Nothing under asbmon:* was visible. Either App Configuration is unreachable
            // or the store is empty; both mean the values in force are not from config.
            _health.ReportFailure("No asbmon:* keys were present in configuration");
        }
    }

    /// <summary>
    /// Values that are each in range but invalid together. Which one is wrong is unknown,
    /// so the whole group returns to what was last in force. That combination passed this
    /// same check, or is the compiled defaults, so the result is always consistent.
    /// </summary>
    private void RejectConflicts(MonitorOptions options)
    {
        foreach (var violation in ConfigurationClamps.ValidateInvariants(options))
        {
            Reject(violation.Keys, violation.Reason);

            switch (violation.Group)
            {
                case SettingGroup.Tick:
                    Accept("tick:deadlineSeconds", _inForce.TickDeadlineSeconds, v => options.TickDeadlineSeconds = v);
                    Accept("tick:perEntityTimeoutSeconds", _inForce.PerEntityTimeoutSeconds, v => options.PerEntityTimeoutSeconds = v);
                    break;

                case SettingGroup.Lease:
                    Accept("lease:durationSeconds", _inForce.LeaseDurationSeconds, v => options.LeaseDurationSeconds = v);
                    Accept("lease:renewSeconds", _inForce.LeaseRenewSeconds, v => options.LeaseRenewSeconds = v);
                    break;

                case SettingGroup.Scan:
                    Accept("scan:maxPeekScanDepth", _inForce.MaxPeekScanDepth, v => options.MaxPeekScanDepth = v);
                    Accept("scan:peekBatchSize", _inForce.PeekBatchSize, v => options.PeekBatchSize = v);
                    break;

                default:
                    throw new InvalidOperationException($"No handling for setting group {violation.Group}.");
            }
        }
    }

    private void BindThresholds(MonitorOptions options, ref bool sawAnyKey)
    {
        if (TryReadPair("threshold:default", out var defaults))
        {
            options.DefaultSev2Seconds = defaults.Sev2Seconds;
            options.DefaultSev1Seconds = defaults.Sev1Seconds;
            sawAnyKey = true;
        }

        if (TryReadPair("threshold:forwarder", out var forwarder))
        {
            options.ForwarderThresholds = forwarder;
            sawAnyKey = true;
        }

        foreach (var criticality in Enum.GetValues<CriticalityClass>())
        {
            var key = $"threshold:class:{criticality.ToString().ToLowerInvariant()}";
            if (TryReadPair(key, out var pair))
            {
                options.ClassThresholds[criticality] = pair;
                sawAnyKey = true;
            }
        }

        var entitySection = _configuration.GetSection($"{Prefix}threshold:entity");
        foreach (var child in entitySection.GetChildren())
        {
            if (TryReadPairFromSection(child, $"threshold:entity:{child.Key}", out var pair))
            {
                options.EntityThresholds[child.Key] = pair;
                sawAnyKey = true;
            }
        }
    }

    private void BindClasses(MonitorOptions options, ref bool sawAnyKey)
    {
        var section = _configuration.GetSection($"{Prefix}class:entity");
        foreach (var child in section.GetChildren())
        {
            if (Enum.TryParse<CriticalityClass>(child.Value, ignoreCase: true, out var parsed))
            {
                options.EntityClasses[child.Key] = parsed;
                _current.Classes[child.Key] = parsed;
                sawAnyKey = true;
            }
            else if (!string.IsNullOrWhiteSpace(child.Value))
            {
                Reject($"class:entity:{child.Key}", $"'{child.Value}' is not a criticality class");

                if (_previous.Classes.TryGetValue(child.Key, out var retained))
                {
                    options.EntityClasses[child.Key] = retained;
                    _current.Classes[child.Key] = retained;
                    sawAnyKey = true;
                }
            }
        }
    }

    /// <summary>Spec FR-033: logged here, and emitted as ConfigRejected (ALR-016) by the next tick.</summary>
    private void Reject(string key, string? reason)
    {
        _log.LogError("Rejected {Key}: {Reason}", key, reason);
        _rejections.Add($"{key} rejected: {reason}");
    }

    private bool TryReadPair(string key, out ThresholdPair pair) =>
        TryReadPairFromSection(_configuration.GetSection($"{Prefix}{key}"), key, out pair);

    private bool TryReadPairFromSection(IConfigurationSection section, string key, out ThresholdPair pair)
    {
        pair = default;

        var rawSev2 = section["sev2"];
        var rawSev1 = section["sev1"];
        if (rawSev2 is null && rawSev1 is null)
        {
            return false;
        }

        if (!int.TryParse(rawSev2, NumberStyles.Integer, CultureInfo.InvariantCulture, out var sev2) ||
            !int.TryParse(rawSev1, NumberStyles.Integer, CultureInfo.InvariantCulture, out var sev1))
        {
            Reject(key, $"sev2='{rawSev2}' and sev1='{rawSev1}' must both be integers");
            return TryRetainPair(key, out pair);
        }

        if (!ConfigurationClamps.IsValidThresholdPair(sev2, sev1, out var reason))
        {
            Reject(key, reason);
            return TryRetainPair(key, out pair);
        }

        pair = new ThresholdPair(sev2, sev1);
        _current.Pairs[key] = pair;
        return true;
    }

    private bool TryRetainPair(string key, out ThresholdPair pair)
    {
        if (!_previous.Pairs.TryGetValue(key, out pair))
        {
            return false;
        }

        _current.Pairs[key] = pair;
        return true;
    }

    private void Accept(string key, int value, Action<int> apply)
    {
        _current.Integers[key] = value;
        apply(value);
    }

    private void RetainInteger(string key, Action<int> apply)
    {
        if (_previous.Integers.TryGetValue(key, out var retained))
        {
            Accept(key, retained, apply);
        }
    }

    private void Bind(string key, Action<int> apply, ref bool sawAnyKey)
    {
        var raw = _configuration[$"{Prefix}{key}"];
        if (string.IsNullOrWhiteSpace(raw))
        {
            return;
        }

        sawAnyKey = true;

        if (!int.TryParse(raw, NumberStyles.Integer, CultureInfo.InvariantCulture, out var value))
        {
            Reject(key, $"'{raw}' is not an integer");
            RetainInteger(key, apply);
            return;
        }

        if (!ConfigurationClamps.IsValidInteger(key, value, out var reason))
        {
            Reject(key, reason);
            RetainInteger(key, apply);
            return;
        }

        Accept(key, value, apply);
    }

    private void BindUnclamped(string key, Action<int> apply, ref bool sawAnyKey)
    {
        var raw = _configuration[$"{Prefix}{key}"];
        if (string.IsNullOrWhiteSpace(raw))
        {
            return;
        }

        sawAnyKey = true;

        if (int.TryParse(raw, NumberStyles.Integer, CultureInfo.InvariantCulture, out var value) && value > 0)
        {
            Accept(key, value, apply);
        }
        else
        {
            Reject(key, $"'{raw}' is not a positive integer");
            RetainInteger(key, apply);
        }
    }

    /// <summary>
    /// The values in force after one pass. Rebuilt on every pass, so a removed key is
    /// forgotten rather than revived by a later invalid edit.
    /// </summary>
    private sealed class Accepted
    {
        public Dictionary<string, int> Integers { get; } = new(StringComparer.OrdinalIgnoreCase);
        public Dictionary<string, ThresholdPair> Pairs { get; } = new(StringComparer.OrdinalIgnoreCase);
        public Dictionary<string, CriticalityClass> Classes { get; } = new(StringComparer.OrdinalIgnoreCase);
    }
}
