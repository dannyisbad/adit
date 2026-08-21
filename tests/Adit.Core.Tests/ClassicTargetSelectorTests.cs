using Adit.Core.Models;
using Adit.Core.Services;

namespace Adit.Core.Tests;

public sealed class ClassicTargetSelectorTests
{
    private const string PhoneContainer = "00000000-0000-0000-0000-0000000000a1";
    private const string HeadphoneContainer = "00000000-0000-0000-0000-0000000000b2";
    private const string MouseContainer = "00000000-0000-0000-0000-0000000000c3";

    [Fact]
    public void Select_PrefersDirectNameMatch()
    {
        var endpoints = new[]
        {
            Classic("Wireless Earbuds", HeadphoneContainer, category: "Audio.Headphone"),
            Classic("iPhone", PhoneContainer)
        };

        var selected = ClassicTargetSelector.Select(endpoints, [], deviceId: null, nameContains: "iPhone");

        Assert.Equal("iPhone", selected?.Name);
    }

    [Fact]
    public void Select_ResolvesLinkToWindowsCodenameThroughSharedContainer()
    {
        // Link to Windows registers the classic endpoint under a vendor codename while the same
        // phone's LE endpoint is named after the phone. A name filter alone finds nothing on the
        // classic side, which previously left the classic target null and stopped ANCS every sync.
        var endpoints = new[]
        {
            Classic("Wireless Earbuds", HeadphoneContainer, category: "Audio.Headphone"),
            Classic("Vendor Codename", PhoneContainer)
        };
        var leDevices = new[]
        {
            Le("Bluetooth Mouse", MouseContainer),
            Le("iPhone", PhoneContainer)
        };

        var selected = ClassicTargetSelector.Select(endpoints, leDevices, deviceId: null, nameContains: "iPhone");

        Assert.Equal("Vendor Codename", selected?.Name);
        Assert.Equal(PhoneContainer, selected?.ContainerId);
    }

    [Fact]
    public void Select_DoesNotCorrelateThroughAnUnrelatedContainer()
    {
        var endpoints = new[] { Classic("Vendor Codename", PhoneContainer) };
        var leDevices = new[] { Le("Bluetooth Mouse", MouseContainer) };

        var selected = ClassicTargetSelector.Select(endpoints, leDevices, deviceId: null, nameContains: "iPhone");

        // No LE device matches the filter, so correlation must not fire; the sole-phone fallback
        // is what legitimately resolves this, and it agrees.
        Assert.Equal("Vendor Codename", selected?.Name);
    }

    [Fact]
    public void Select_FallsBackToTheOnlyPairedPhone()
    {
        var endpoints = new[]
        {
            Classic("Wireless Earbuds", HeadphoneContainer, category: "Audio.Headphone"),
            Classic("Some Codename", PhoneContainer)
        };

        var selected = ClassicTargetSelector.Select(endpoints, [], deviceId: null, nameContains: "iPhone");

        Assert.Equal("Some Codename", selected?.Name);
    }

    [Fact]
    public void Select_LeavesAmbiguityUnresolvedWhenTwoPhonesArePaired()
    {
        // Guessing between two phones would silently sync the wrong device, so the user has to
        // disambiguate instead.
        var endpoints = new[]
        {
            Classic("Codename A", PhoneContainer),
            Classic("Codename B", "11111111-2222-3333-4444-555555555555")
        };

        var selected = ClassicTargetSelector.Select(endpoints, [], deviceId: null, nameContains: "iPhone");

        Assert.Null(selected);
    }

    [Fact]
    public void Select_CorrelationWinsOverTheSolePhoneFallback()
    {
        var endpoints = new[]
        {
            Classic("Codename A", PhoneContainer),
            Classic("Codename B", "11111111-2222-3333-4444-555555555555")
        };
        var leDevices = new[] { Le("iPhone", "11111111-2222-3333-4444-555555555555") };

        var selected = ClassicTargetSelector.Select(endpoints, leDevices, deviceId: null, nameContains: "iPhone");

        Assert.Equal("Codename B", selected?.Name);
    }

    [Fact]
    public void Select_NeverReturnsALowEnergyEndpoint()
    {
        // The classic target feeds MAP and PBAP, which do not exist over LE.
        var endpoints = new[]
        {
            new BluetoothEndpointRecord(
                "le", "le-1", "iPhone", true, null, null, true, true, PhoneContainer, "Communication.Phone")
        };

        var selected = ClassicTargetSelector.Select(endpoints, [], deviceId: null, nameContains: "iPhone");

        Assert.Null(selected);
    }

    [Fact]
    public void Select_HonoursAnExplicitDeviceId()
    {
        var endpoints = new[]
        {
            Classic("Vendor Codename", PhoneContainer, id: "classic-1"),
            Classic("Other Phone", "11111111-2222-3333-4444-555555555555", id: "classic-2")
        };

        var selected = ClassicTargetSelector.Select(endpoints, [], deviceId: "classic-2", nameContains: "iPhone");

        Assert.Equal("Other Phone", selected?.Name);
    }

    [Fact]
    public void Select_DoesNotFallBackWhenAnExplicitDeviceIdIsUnknown()
    {
        var endpoints = new[] { Classic("Vendor Codename", PhoneContainer, id: "classic-1") };

        var selected = ClassicTargetSelector.Select(endpoints, [], deviceId: "missing", nameContains: null);

        Assert.Null(selected);
    }

    [Fact]
    public void Select_PrefersTheConnectedCandidateWhenCorrelating()
    {
        var endpoints = new[]
        {
            Classic("Codename Stale", PhoneContainer, id: "classic-1", isConnected: false, isPresent: false),
            Classic("Codename Live", PhoneContainer, id: "classic-2", isConnected: true)
        };
        var leDevices = new[] { Le("iPhone", PhoneContainer) };

        var selected = ClassicTargetSelector.Select(endpoints, leDevices, deviceId: null, nameContains: "iPhone");

        Assert.Equal("Codename Live", selected?.Name);
    }

    [Fact]
    public void Select_ReturnsNullWhenNothingIsPaired()
    {
        Assert.Null(ClassicTargetSelector.Select([], [], deviceId: null, nameContains: "iPhone"));
    }

    private static BluetoothEndpointRecord Classic(
        string name,
        string containerId,
        string category = "Communication.Phone",
        string? id = null,
        bool isConnected = true,
        bool isPresent = true)
    {
        return new BluetoothEndpointRecord(
            "classic",
            id ?? $"classic-{name}",
            name,
            IsPaired: true,
            AepAddress: null,
            BluetoothAddress: null,
            IsConnected: isConnected,
            IsPresent: isPresent,
            ContainerId: containerId,
            Category: category);
    }

    private static BluetoothLeDeviceRecord Le(string name, string containerId)
    {
        return new BluetoothLeDeviceRecord(
            $"le-{name}",
            name,
            IsPaired: true,
            Address: null,
            IsConnected: true,
            IsPresent: true,
            ContainerId: containerId);
    }
}
