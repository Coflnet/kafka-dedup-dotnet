using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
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
        if (TryValidate(material, out var summary, out _))
            Summary = summary;
    }

    public string Key => $"{certificatePath}|{keyPath}|{caPath}";

    /// <summary>Subject, expiry and certificate hash of the last accepted change (never key material).</summary>
    public string Summary { get; private set; } = "unknown certificate";

    public TlsMaterialChange Check()
    {
        if (!TryRead(out var material))
            return TlsMaterialChange.Invalid;
        if (material.Fingerprint == acceptedFingerprint)
            return TlsMaterialChange.Unchanged;
        if (!TryValidate(material, out var summary, out var failure))
            return ReportInvalid(material.Fingerprint, failure);

        acceptedFingerprint = material.Fingerprint;
        reportedInvalidFingerprint = null;
        Summary = summary;
        return TlsMaterialChange.Changed;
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

    private static bool TryValidate(TlsMaterial material, out string summary, out string failure)
    {
        summary = null;
        failure = null;
        try
        {
            EnsureCaParses(material.Ca);
            using var certificate = X509Certificate2.CreateFromPem(Encoding.UTF8.GetString(material.Certificate), Encoding.UTF8.GetString(material.Key));
            if (certificate.NotAfter.ToUniversalTime() <= DateTime.UtcNow)
                throw new CryptographicException("certificate already expired");
            summary = Describe(certificate);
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
}

/// <summary>
/// Opt-in (<c>KAFKA:TLS:RELOAD_ON_CHANGE</c>) watcher that decides when the Kafka clients have to be
/// rebuilt because their TLS client certificate was renewed. It is polled from the consume loop at
/// the safe point between batches, so it is single-threaded by design.
/// </summary>
internal sealed class TlsReloadMonitor
{
    internal const string EnabledKey = "KAFKA:TLS:RELOAD_ON_CHANGE";
    internal static readonly TimeSpan DefaultPollInterval = TimeSpan.FromSeconds(30);
    private static readonly Counter Reloads = Metrics.CreateCounter("kafka_dedup_tls_reloads_total", "How often the Kafka consumer and producer were rebuilt because the TLS client certificate changed");

    private readonly IReadOnlyList<TlsFileChangeDetector> detectors;
    private readonly TimeSpan pollInterval;
    private readonly Func<DateTime> utcNow;
    private DateTime nextPollUtc;
    private DateTime reloadNotBeforeUtc = DateTime.MinValue;
    private bool reloadPending;
    private bool materialInvalid;

    public TlsReloadMonitor(IReadOnlyList<TlsFileChangeDetector> detectors, TimeSpan pollInterval, Func<DateTime> utcNow)
    {
        this.detectors = detectors;
        this.pollInterval = pollInterval;
        this.utcNow = utcNow;
        nextPollUtc = utcNow() + pollInterval;
    }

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
        return new TlsReloadMonitor(detectors, DefaultPollInterval, () => DateTime.UtcNow);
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

    public void RecordReload() => Reloads.Inc();

    internal int WatchedCertificates => detectors.Count;

    public string Describe() => string.Join("; ", detectors.Select(d => d.Summary));

    private void PollIfDue(DateTime now)
    {
        if (now < nextPollUtc)
            return;
        nextPollUtc = now + pollInterval;

        // Check every detector so each one updates its own baseline, even after one reported a change.
        var results = detectors.Select(d => d.Check()).ToList();
        materialInvalid = results.Contains(TlsMaterialChange.Invalid);
        reloadPending |= results.Contains(TlsMaterialChange.Changed);
    }
}
