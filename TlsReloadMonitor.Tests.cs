using System;
using System.Collections.Generic;
using System.IO;
using System.Reflection;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Threading;
using System.Threading.Tasks;
using Confluent.Kafka;
using Microsoft.Extensions.Configuration;
using NUnit.Framework;

// DispatchProxy emits FakeConsumer into "ProxyBuilder"; it must see the internal Carrier type.
// Lives in a *.Tests.cs file, so it is compiled out of Release builds.
[assembly: System.Runtime.CompilerServices.InternalsVisibleTo("ProxyBuilder")]

namespace Coflnet.Kafka.Dedup.Test;

public class TlsReloadMonitorTest
{
    private static readonly TimeSpan Interval = TimeSpan.FromSeconds(30);
    private string dir;
    private string certPath;
    private string keyPath;
    private string caPath;
    private DateTime now;

    [SetUp]
    public void SetUp()
    {
        dir = Path.Combine(TestContext.CurrentContext.WorkDirectory, "tls-reload-tests", Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        certPath = Path.Combine(dir, "tls.crt");
        keyPath = Path.Combine(dir, "tls.key");
        caPath = Path.Combine(dir, "kafka-ca.crt");
        WritePair(certPath, keyPath, NewPair("leaf-1"));
        File.WriteAllText(caPath, NewPair("ca").Certificate);
        now = new DateTime(2026, 11, 9, 0, 0, 0, DateTimeKind.Utc);
    }

    [TearDown]
    public void TearDown() => Directory.Delete(dir, recursive: true);

    [Test]
    public void UnchangedFilesDoNotReport()
    {
        var detector = new TlsFileChangeDetector(certPath, keyPath, caPath);
        Assert.That(detector.Check(), Is.EqualTo(TlsMaterialChange.Unchanged));
        File.SetLastWriteTimeUtc(certPath, DateTime.UtcNow.AddMinutes(5)); // touch without content change
        Assert.That(detector.Check(), Is.EqualTo(TlsMaterialChange.Unchanged));
    }

    [Test]
    public void RenewedPairIsReportedOnce()
    {
        var detector = new TlsFileChangeDetector(certPath, keyPath, caPath);
        WritePair(certPath, keyPath, NewPair("leaf-2"));
        Assert.That(detector.Check(), Is.EqualTo(TlsMaterialChange.Changed));
        Assert.That(detector.Summary, Does.Contain("subject=leaf-2").And.Not.Contain("PRIVATE"));
        Assert.That(detector.Check(), Is.EqualTo(TlsMaterialChange.Unchanged));
    }

    [Test]
    public void CertificateWithoutMatchingKeyIsRejectedUntilKeyArrives()
    {
        var detector = new TlsFileChangeDetector(certPath, keyPath, caPath);
        var renewed = NewPair("leaf-2");
        File.WriteAllText(certPath, renewed.Certificate); // key still the old one
        Assert.That(detector.Check(), Is.EqualTo(TlsMaterialChange.Invalid));
        Assert.That(detector.Check(), Is.EqualTo(TlsMaterialChange.Invalid), "must keep retrying, not accept the bad pair");

        File.WriteAllText(keyPath, renewed.Key);
        Assert.That(detector.Check(), Is.EqualTo(TlsMaterialChange.Changed));
    }

    [Test]
    public void HalfWrittenCertificateIsRejected()
    {
        var detector = new TlsFileChangeDetector(certPath, keyPath, caPath);
        var renewed = NewPair("leaf-2");
        File.WriteAllText(certPath, renewed.Certificate[..(renewed.Certificate.Length / 2)]);
        File.WriteAllText(keyPath, renewed.Key);
        Assert.That(detector.Check(), Is.EqualTo(TlsMaterialChange.Invalid));
    }

    [Test]
    public void ExpiredCertificateIsRejected()
    {
        var detector = new TlsFileChangeDetector(certPath, keyPath, caPath);
        WritePair(certPath, keyPath, NewPair("leaf-expired", DateTimeOffset.UtcNow.AddHours(-1)));
        Assert.That(detector.Check(), Is.EqualTo(TlsMaterialChange.Invalid));
    }

    [Test]
    public void SummaryDescribesTheCurrentCertificateBeforeAnyChange()
    {
        var detector = new TlsFileChangeDetector(certPath, keyPath, caPath);
        Assert.That(detector.Summary, Does.Contain("subject=leaf-1"));
    }

    [Test]
    public void MissingFileIsRejected()
    {
        var detector = new TlsFileChangeDetector(certPath, keyPath, caPath);
        File.Delete(keyPath);
        Assert.That(detector.Check(), Is.EqualTo(TlsMaterialChange.Invalid));
    }

    [Test]
    public void ChangedCaAloneIsReported()
    {
        var detector = new TlsFileChangeDetector(certPath, keyPath, caPath);
        File.WriteAllText(caPath, NewPair("ca-2").Certificate);
        Assert.That(detector.Check(), Is.EqualTo(TlsMaterialChange.Changed));
    }

    [Test]
    public void KubeletSymlinkSwapIsDetected()
    {
        if (OperatingSystem.IsWindows())
            Assert.Ignore("kubelet volume layout is Linux-only");

        var mount = Path.Combine(dir, "mount");
        WriteGeneration(mount, "..v1", NewPair("leaf-1"));
        Directory.CreateSymbolicLink(Path.Combine(mount, "..data"), "..v1");
        File.CreateSymbolicLink(Path.Combine(mount, "tls.crt"), "..data/tls.crt");
        File.CreateSymbolicLink(Path.Combine(mount, "tls.key"), "..data/tls.key");
        var detector = new TlsFileChangeDetector(Path.Combine(mount, "tls.crt"), Path.Combine(mount, "tls.key"));

        WriteGeneration(mount, "..v2", NewPair("leaf-2"));
        SwapDataLink(mount, "..v2");

        Assert.That(detector.Check(), Is.EqualTo(TlsMaterialChange.Changed));
        Assert.That(detector.Summary, Does.Contain("subject=leaf-2"));
    }

    [Test]
    public void ReloadIsOffByDefault()
    {
        var config = Config(new() { ["KAFKA:TLS:CERTIFICATE_LOCATION"] = certPath, ["KAFKA:TLS:KEY_LOCATION"] = keyPath });
        Assert.That(TlsReloadMonitor.FromConfiguration(config, config.GetSection("KAFKA")), Is.Null);
    }

    [Test]
    public void ReloadNeedsACertificateToWatch()
    {
        var config = Config(new() { ["KAFKA:TLS:RELOAD_ON_CHANGE"] = "true", ["KAFKA:BROKERS"] = "localhost:9092" });
        Assert.That(TlsReloadMonitor.FromConfiguration(config, config.GetSection("KAFKA")), Is.Null);
    }

    [Test]
    public void SharedSourceAndTargetFilesAreWatchedOnce()
    {
        var config = Config(new() { ["KAFKA:TLS:RELOAD_ON_CHANGE"] = "true", ["KAFKA:TLS:CERTIFICATE_LOCATION"] = certPath, ["KAFKA:TLS:KEY_LOCATION"] = keyPath });
        var section = config.GetSection("KAFKA");
        var monitor = TlsReloadMonitor.FromConfiguration(config, section, section);
        Assert.That(monitor, Is.Not.Null);
        Assert.That(monitor.WatchedCertificates, Is.EqualTo(1));
    }

    [Test]
    public void ChangeIsOnlyNoticedAfterThePollIntervalAndFiresOnce()
    {
        var monitor = NewMonitor();
        WritePair(certPath, keyPath, NewPair("leaf-2"));
        Assert.That(monitor.ShouldReloadNow(0), Is.False, "polled before the interval elapsed");

        now += Interval;
        Assert.That(monitor.ShouldReloadNow(0), Is.True);
        Assert.That(monitor.ShouldReloadNow(0), Is.False);
        now += Interval;
        Assert.That(monitor.ShouldReloadNow(0), Is.False);
    }

    [Test]
    public void UnchangedFilesNeverRequestAReload()
    {
        var monitor = NewMonitor();
        for (var i = 0; i < 5; i++)
        {
            now += Interval;
            Assert.That(monitor.ShouldReloadNow(0), Is.False);
        }
    }

    [Test]
    public void ReloadWaitsUntilNoMessageIsBuffered()
    {
        var monitor = NewMonitor();
        WritePair(certPath, keyPath, NewPair("leaf-2"));
        now += Interval;
        Assert.That(monitor.ShouldReloadNow(3), Is.False, "consumed messages are still waiting for dispatch");
        Assert.That(monitor.ShouldReloadNow(0), Is.True, "the pending change must survive until the safe point");
    }

    [Test]
    public void MismatchedPairKeepsTheOldClientsAndRetries()
    {
        var monitor = NewMonitor();
        var renewed = NewPair("leaf-2");
        File.WriteAllText(certPath, renewed.Certificate);
        now += Interval;
        Assert.That(monitor.ShouldReloadNow(0), Is.False);

        File.WriteAllText(keyPath, renewed.Key);
        Assert.That(monitor.ShouldReloadNow(0), Is.False, "not re-polled before the interval");
        now += Interval;
        Assert.That(monitor.ShouldReloadNow(0), Is.True);
    }

    [Test]
    public void InvalidSecondCertificateBlocksTheReload()
    {
        var otherCert = Path.Combine(dir, "other.crt");
        var otherKey = Path.Combine(dir, "other.key");
        WritePair(otherCert, otherKey, NewPair("other-1"));
        var monitor = NewMonitor(new TlsFileChangeDetector(otherCert, otherKey));
        WritePair(certPath, keyPath, NewPair("leaf-2"));
        File.WriteAllText(otherCert, NewPair("other-2").Certificate); // key not yet renewed
        now += Interval;
        Assert.That(monitor.ShouldReloadNow(0), Is.False, "the producer would be built from a broken pair");

        File.WriteAllText(otherKey, "broken"); // still broken: keeps blocking
        now += Interval;
        Assert.That(monitor.ShouldReloadNow(0), Is.False);

        WritePair(otherCert, otherKey, NewPair("other-3"));
        now += Interval;
        Assert.That(monitor.ShouldReloadNow(0), Is.True);
    }

    [Test]
    public void PostponedReloadIsRetriedAfterTheInterval()
    {
        var monitor = NewMonitor();
        WritePair(certPath, keyPath, NewPair("leaf-2"));
        now += Interval;
        Assert.That(monitor.ShouldReloadNow(0), Is.True);

        monitor.Postpone();
        Assert.That(monitor.ShouldReloadNow(0), Is.False);
        now += Interval;
        Assert.That(monitor.ShouldReloadNow(0), Is.True);
    }

    [Test]
    public async Task DedupLoopExitsForReloadAtTheSafePoint()
    {
        var monitor = NewMonitor();
        WritePair(certPath, keyPath, NewPair("leaf-2"));
        now += Interval;
        var consumer = FakeConsumer.Create(out var fake);
        using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(10)); // safety net only

        var exit = await new Deduper(monitor).DedupBatch(null, consumer, null, stop.Token);

        Assert.That(exit, Is.EqualTo(Deduper.DedupExit.TlsReload));
        Assert.That(stop.IsCancellationRequested, Is.False);
        Assert.That(fake.ConsumeCalls, Is.Zero, "nothing may be consumed once a reload is due");
    }

    [Test]
    public async Task DedupLoopKeepsConsumingWhileCertificateIsUnchanged()
    {
        var monitor = NewMonitor();
        var consumer = FakeConsumer.Create(out var fake);
        using var stop = new CancellationTokenSource();
        fake.OnConsume = calls =>
        {
            now += Interval; // every loop iteration polls the files
            if (calls >= 20)
                stop.Cancel();
        };

        var exit = await new Deduper(monitor).DedupBatch(null, consumer, null, stop.Token);

        Assert.That(exit, Is.EqualTo(Deduper.DedupExit.Stopped));
        Assert.That(fake.ConsumeCalls, Is.GreaterThanOrEqualTo(20));
    }

    private TlsReloadMonitor NewMonitor(params TlsFileChangeDetector[] extra)
    {
        var detectors = new List<TlsFileChangeDetector> { new(certPath, keyPath, caPath) };
        detectors.AddRange(extra);
        return new TlsReloadMonitor(detectors, Interval, () => now);
    }

    private static IConfiguration Config(Dictionary<string, string> values) => new ConfigurationBuilder().AddInMemoryCollection(values).Build();

    private static (string Certificate, string Key) NewPair(string commonName, DateTimeOffset? notAfter = null)
    {
        using var key = RSA.Create(2048);
        var request = new CertificateRequest($"CN={commonName}", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        var expires = notAfter ?? DateTimeOffset.UtcNow.AddHours(24);
        using var certificate = request.CreateSelfSigned(expires.AddHours(-24), expires);
        return (certificate.ExportCertificatePem(), key.ExportRSAPrivateKeyPem()); // PKCS#1, cert-manager's default encoding
    }

    private static void WritePair(string certPath, string keyPath, (string Certificate, string Key) pair)
    {
        File.WriteAllText(certPath, pair.Certificate);
        File.WriteAllText(keyPath, pair.Key);
    }

    private static void WriteGeneration(string mount, string name, (string Certificate, string Key) pair)
    {
        var generation = Path.Combine(mount, name);
        Directory.CreateDirectory(generation);
        WritePair(Path.Combine(generation, "tls.crt"), Path.Combine(generation, "tls.key"), pair);
    }

    /// <summary>Replaces <c>..data</c> the way the kubelet does: a new link renamed over the old one.</summary>
    private static void SwapDataLink(string mount, string target)
    {
        var temporary = Path.Combine(mount, "..data_tmp");
        Directory.CreateSymbolicLink(temporary, target);
        if (rename(temporary, Path.Combine(mount, "..data")) != 0)
            throw new IOException($"rename failed with errno {Marshal.GetLastPInvokeError()}");
    }

    [DllImport("libc", SetLastError = true)]
    private static extern int rename(string oldPath, string newPath);
}

/// <summary>Minimal IConsumer stand-in: every Consume returns no message.</summary>
public class FakeConsumer : DispatchProxy
{
    public int ConsumeCalls { get; private set; }
    public Action<int> OnConsume { get; set; }

    internal static IConsumer<string, Carrier> Create(out FakeConsumer fake)
    {
        var consumer = Create<IConsumer<string, Carrier>, FakeConsumer>();
        fake = (FakeConsumer)(object)consumer;
        return consumer;
    }

    protected override object Invoke(MethodInfo targetMethod, object[] args)
    {
        if (targetMethod.Name == nameof(IConsumer<string, Carrier>.Consume))
        {
            ConsumeCalls++;
            OnConsume?.Invoke(ConsumeCalls);
            return null;
        }
        if (targetMethod.ReturnType == typeof(void))
            return null;
        throw new NotSupportedException($"{targetMethod.Name} is not expected during the dedup loop test");
    }
}
