using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Threading;
using Microsoft.Extensions.Configuration;
using Prometheus;

namespace Coflnet.Kafka.Dedup;

internal enum TlsMaterialChange { Unchanged, Changed, Invalid }

/// <summary>
/// Detects a content change of one Kafka client certificate/key (and optional CA) file set.
/// Compares a SHA-256 fingerprint of the file contents instead of relying on FileSystemWatcher,
/// so the kubelet's atomic <c>..data</c> symlink swap of mounted Secrets is picked up reliably.
/// A changed set is only accepted once the certificate parses and matches the private key;
/// a half-written, mismatched or already expired set is reported as <see cref="TlsMaterialChange.Invalid"/>
/// and re-checked on the next call.
/// </summary>
internal sealed class TlsFileChangeDetector
{
    private readonly string certificatePath;
    private readonly string keyPath;
    private readonly string caPath;
    private string acceptedFingerprint;
    private string reportedInvalidFingerprint;

    public TlsFileChangeDetector(string certificatePath, string keyPath, string caPath = null)
    {
        this.certificatePath = certificatePath;
        this.keyPath = keyPath;
        this.caPath = string.IsNullOrWhiteSpace(caPath) ? null : caPath;
        // Baseline is whatever the clients were just built from, valid or not.
        if (!TryRead(out var material))
            return;
        acceptedFingerprint = material.Fingerprint;
        if (TryValidate(material, out var accepted, out _))
            Accept(accepted);
    }

    public string Key => $"{certificatePath}|{keyPath}|{caPath}";

    /// <summary>Subject, expiry and certificate hash of the last accepted change (never key material).</summary>
    public string Summary { get; private set; } = "unknown certificate";

    /// <summary>Expiry of the last accepted certificate; null while none was valid.</summary>
    public DateTime? NotAfterUtc { get; private set; }

    public TlsMaterialChange Check()
    {
        if (!TryRead(out var material))
            return TlsMaterialChange.Invalid;
        if (material.Fingerprint == acceptedFingerprint)
            return TlsMaterialChange.Unchanged;
        if (!TryValidate(material, out var accepted, out var failure))
            return ReportInvalid(material.Fingerprint, failure);

        acceptedFingerprint = material.Fingerprint;
        reportedInvalidFingerprint = null;
        Accept(accepted);
        return TlsMaterialChange.Changed;
    }

    private void Accept(AcceptedCertificate accepted)
    {
        Summary = accepted.Summary;
        NotAfterUtc = accepted.NotAfterUtc;
    }

    private TlsMaterialChange ReportInvalid(string fingerprint, string failure)
    {
        if (reportedInvalidFingerprint != fingerprint)
            Console.WriteLine($"Kafka TLS material at {certificatePath} changed but is not usable yet ({failure}); keeping the current clients and retrying.");
        reportedInvalidFingerprint = fingerprint;
        return TlsMaterialChange.Invalid;
    }

    private bool TryRead(out TlsMaterial material)
    {
        material = null;
        try
        {
            var certificate = File.ReadAllBytes(certificatePath);
            var key = File.ReadAllBytes(keyPath);
            var ca = caPath == null ? Array.Empty<byte>() : File.ReadAllBytes(caPath);
            material = new TlsMaterial(certificate, key, ca, Fingerprint(certificate, key, ca));
            return true;
        }
        catch (Exception e) when (e is IOException || e is UnauthorizedAccessException)
        {
            return false;
        }
    }

    private static string Fingerprint(params byte[][] parts)
    {
        using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        foreach (var part in parts)
            hash.AppendData(SHA256.HashData(part)); // hash of hashes keeps the file boundaries distinct
        return Convert.ToHexString(hash.GetHashAndReset());
    }

    private static bool TryValidate(TlsMaterial material, out AcceptedCertificate accepted, out string failure)
    {
        accepted = null;
        failure = null;
        try
        {
            EnsureCaParses(material.Ca);
            using var certificate = X509Certificate2.CreateFromPem(Encoding.UTF8.GetString(material.Certificate), Encoding.UTF8.GetString(material.Key));
            var notAfterUtc = certificate.NotAfter.ToUniversalTime();
            if (notAfterUtc <= DateTime.UtcNow)
                throw new CryptographicException("certificate already expired");
            accepted = new AcceptedCertificate(Describe(certificate), notAfterUtc);
            return true;
        }
        catch (Exception e) when (e is CryptographicException || e is ArgumentException)
        {
            failure = e.GetType().Name; // the message could quote PEM content — keep it out of the log
            return false;
        }
    }

    private static void EnsureCaParses(byte[] ca)
    {
        if (ca.Length == 0)
            return;
        var collection = new X509Certificate2Collection();
        collection.ImportFromPem(Encoding.UTF8.GetString(ca));
        var count = collection.Count;
        foreach (var certificate in collection)
            certificate.Dispose();
        if (count == 0)
            throw new CryptographicException("CA file contains no certificate");
    }

    private static string Describe(X509Certificate2 certificate)
    {
        var name = certificate.GetNameInfo(X509NameType.SimpleName, false);
        var hash = certificate.GetCertHashString(HashAlgorithmName.SHA256)[..16];
        return $"subject={name} notAfter={certificate.NotAfter.ToUniversalTime():o} sha256={hash}";
    }

    private sealed record TlsMaterial(byte[] Certificate, byte[] Key, byte[] Ca, string Fingerprint);

    private sealed record AcceptedCertificate(string Summary, DateTime NotAfterUtc);
}

/// <summary>
/// Opt-in (<c>KAFKA:TLS:RELOAD_ON_CHANGE</c>) watcher that decides when the Kafka clients have to be
/// rebuilt because their TLS client certificate was renewed. It is polled from the consume loop at
/// the safe point between batches; only the metric values are read from another (scrape) thread.
/// </summary>
internal sealed class TlsReloadMonitor
{
    internal const string EnabledKey = "KAFKA:TLS:RELOAD_ON_CHANGE";
    internal static readonly TimeSpan DefaultPollInterval = TimeSpan.FromSeconds(30);
    internal static readonly Counter ReloadsTotal = Metrics.CreateCounter("kafka_dedup_tls_reloads_total", "How often the Kafka consumer and producer were rebuilt because the TLS client certificate changed");

    private readonly IReadOnlyList<TlsFileChangeDetector> detectors;
    private readonly TimeSpan pollInterval;
    private readonly Func<DateTime> utcNow;
    private DateTime nextPollUtc;
    private DateTime reloadNotBeforeUtc = DateTime.MinValue;
    private bool reloadPending;
    private bool materialInvalid;
    private long pendingSinceTicks; // 0 = nothing waiting; read by the scrape thread

    public TlsReloadMonitor(IReadOnlyList<TlsFileChangeDetector> detectors, TimeSpan pollInterval, Func<DateTime> utcNow)
    {
        this.detectors = detectors;
        this.pollInterval = pollInterval;
        this.utcNow = utcNow;
        nextPollUtc = utcNow() + pollInterval;
        // Created here, not statically, so the gauges only exist when reloading is enabled.
        CertNotAfterSeconds = Metrics.CreateGauge("kafka_dedup_tls_cert_not_after_seconds", "Unix time of the notAfter of the TLS client certificate the current Kafka clients were built from (earliest of all watched certificates)");
        ReloadPendingSeconds = Metrics.CreateGauge("kafka_dedup_tls_reload_pending_seconds", "Seconds a changed TLS client certificate has been waiting to be applied to the Kafka clients, 0 when none");
        PublishAppliedCertificate();
        PublishPending();
    }

    internal Gauge CertNotAfterSeconds { get; }
    internal Gauge ReloadPendingSeconds { get; }
    internal int WatchedCertificates => detectors.Count;

    /// <returns>null when reloading is disabled or there is no client certificate to watch.</returns>
    public static TlsReloadMonitor FromConfiguration(IConfiguration config, params IConfiguration[] kafkaSections)
    {
        if (!IsEnabled(config))
            return null;

        var detectors = kafkaSections.Select(CreateDetector).Where(d => d != null).DistinctBy(d => d.Key).ToList();
        if (detectors.Count == 0)
        {
            Console.WriteLine($"{EnabledKey} is on but no Kafka TLS certificate/key is configured; nothing to reload.");
            return null;
        }

        Console.WriteLine($"Kafka TLS reload on change enabled for {detectors.Count} certificate(s), polling every {DefaultPollInterval.TotalSeconds:0}s.");
        var monitor = new TlsReloadMonitor(detectors, DefaultPollInterval, () => DateTime.UtcNow);
        // Keeps the pending gauge growing even if the consume loop stops polling.
        Metrics.DefaultRegistry.AddBeforeCollectCallback(monitor.PublishPending);
        return monitor;
    }

    internal static bool IsEnabled(IConfiguration config) => bool.TryParse(config[EnabledKey], out var enabled) && enabled;

    private static TlsFileChangeDetector CreateDetector(IConfiguration section)
    {
        var certificate = section["TLS:CERTIFICATE_LOCATION"];
        var key = section["TLS:KEY_LOCATION"];
        if (string.IsNullOrWhiteSpace(certificate) || string.IsNullOrWhiteSpace(key))
            return null;
        return new TlsFileChangeDetector(certificate, key, section["TLS:CA_LOCATION"]);
    }

    /// <summary>
    /// Called at the safe point between batches. Returns true exactly once per accepted change, and
    /// only while no consumed message is waiting to be dispatched and every watched file set is valid.
    /// </summary>
    public bool ShouldReloadNow(int bufferedMessages)
    {
        var now = utcNow();
        PollIfDue(now);
        PublishPending();
        if (!reloadPending || materialInvalid || bufferedMessages > 0 || now < reloadNotBeforeUtc)
            return false;
        reloadPending = false;
        return true;
    }

    /// <summary>The clients could not be released cleanly; try the reload again after the next poll interval.</summary>
    public void Postpone()
    {
        reloadPending = true;
        reloadNotBeforeUtc = utcNow() + pollInterval;
    }

    /// <summary>The clients were rebuilt from the accepted certificate files.</summary>
    public void RecordReload()
    {
        ReloadsTotal.Inc();
        Interlocked.Exchange(ref pendingSinceTicks, 0);
        PublishAppliedCertificate();
        PublishPending();
    }

    public string Describe() => string.Join("; ", detectors.Select(d => d.Summary));

    internal void PublishPending()
    {
        var since = Interlocked.Read(ref pendingSinceTicks);
        var waited = since == 0 ? 0 : (utcNow() - new DateTime(since, DateTimeKind.Utc)).TotalSeconds;
        ReloadPendingSeconds.Set(Math.Max(0, waited));
    }

    private void PublishAppliedCertificate()
    {
        var notAfter = detectors.Select(d => d.NotAfterUtc).Where(n => n.HasValue).Min();
        CertNotAfterSeconds.Set(notAfter.HasValue ? new DateTimeOffset(notAfter.Value).ToUnixTimeSeconds() : 0);
    }

    private void PollIfDue(DateTime now)
    {
        if (now < nextPollUtc)
            return;
        nextPollUtc = now + pollInterval;

        // Check every detector so each one updates its own baseline, even after one reported a change.
        var results = detectors.Select(d => d.Check()).ToList();
        materialInvalid = results.Contains(TlsMaterialChange.Invalid);
        reloadPending |= results.Contains(TlsMaterialChange.Changed);
        TrackPendingSince(now);
    }

    /// <summary>An accepted change or a changed-but-invalid set both count as waiting to be applied.</summary>
    private void TrackPendingSince(DateTime now)
    {
        if (!reloadPending && !materialInvalid)
        {
            Interlocked.Exchange(ref pendingSinceTicks, 0);
            return;
        }
        Interlocked.CompareExchange(ref pendingSinceTicks, now.Ticks, 0);
    }
}
