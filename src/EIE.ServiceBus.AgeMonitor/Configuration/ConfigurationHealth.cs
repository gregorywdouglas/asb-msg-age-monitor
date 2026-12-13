namespace EIE.ServiceBus.AgeMonitor.Configuration;

/// <summary>
/// Tracks whether the App Configuration snapshot in memory is fresh. Spec FR-034 /
/// FR-036: a config-plane blip must degrade the monitor to stale thresholds, never
/// stop it — thresholds change monthly, message ages change every 60 seconds.
/// </summary>
public interface IConfigurationHealth
{
    bool IsAvailable { get; }

    bool HasEverLoaded { get; }

    DateTimeOffset? LastSuccessfulRefreshUtc { get; }

    void ReportSuccess();

    void ReportFailure(string reason);

    string? LastFailureReason { get; }

    /// <summary>
    /// Spec FR-033: every value the latest configuration pass rejected, empty when there
    /// were none. Replaces the previous pass's list.
    /// </summary>
    void ReportRejections(IReadOnlyCollection<string> rejections);

    /// <summary>
    /// Rejections still present in configuration that have not been drained before. Each
    /// is returned once, and again only if it is corrected and then reintroduced.
    /// </summary>
    IReadOnlyList<string> DrainRejections();
}

public sealed class ConfigurationHealth : IConfigurationHealth
{
    private readonly TimeProvider _clock;
    private readonly Lock _gate = new();

    private bool _isAvailable;
    private bool _hasEverLoaded;
    private DateTimeOffset? _lastSuccess;
    private string? _lastFailureReason;
    private HashSet<string> _rejections = new(StringComparer.Ordinal);
    private readonly HashSet<string> _drainedRejections = new(StringComparer.Ordinal);

    public ConfigurationHealth(TimeProvider clock) => _clock = clock;

    public bool IsAvailable
    {
        get { lock (_gate) { return _isAvailable; } }
    }

    public bool HasEverLoaded
    {
        get { lock (_gate) { return _hasEverLoaded; } }
    }

    public DateTimeOffset? LastSuccessfulRefreshUtc
    {
        get { lock (_gate) { return _lastSuccess; } }
    }

    public string? LastFailureReason
    {
        get { lock (_gate) { return _lastFailureReason; } }
    }

    public void ReportSuccess()
    {
        lock (_gate)
        {
            _isAvailable = true;
            _hasEverLoaded = true;
            _lastSuccess = _clock.GetUtcNow();
            _lastFailureReason = null;
        }
    }

    public void ReportFailure(string reason)
    {
        lock (_gate)
        {
            _isAvailable = false;
            _lastFailureReason = reason;
        }
    }

    public void ReportRejections(IReadOnlyCollection<string> rejections)
    {
        lock (_gate)
        {
            _rejections = new HashSet<string>(rejections, StringComparer.Ordinal);
            _drainedRejections.IntersectWith(_rejections);
        }
    }

    public IReadOnlyList<string> DrainRejections()
    {
        lock (_gate)
        {
            return _rejections.Where(_drainedRejections.Add).ToList();
        }
    }
}
