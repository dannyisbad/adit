using Adit.Core.Models;

namespace Adit.Core.Services;

/// <summary>
/// Chooses the classic (BR/EDR) endpoint that MAP and PBAP talk to, and that ANCS startup is
/// gated behind.
/// </summary>
/// <remarks>
/// Selection is pure so it can be exercised without Bluetooth hardware; <see cref="DeviceCatalog"/>
/// supplies the live device lists.
///
/// Matching on name alone is not enough. Link to Windows registers the classic endpoint under a
/// vendor-assigned codename rather than the phone's own name, while the LE endpoint the same phone
/// exposes is named after the phone. A name filter tuned to the LE name therefore resolves nothing
/// on the classic side, and because the sync loop stops the ANCS session whenever the classic
/// target is missing, notifications never start at all.
///
/// Windows already groups both endpoints of one physical device under a shared container ID, so
/// when the name filter comes up empty we correlate through it instead of forcing the user to
/// discover and configure a codename.
/// </remarks>
public static class ClassicTargetSelector
{
    private const string ClassicTransport = "classic";
    private const string PhoneCategory = "Communication.Phone";

    /// <param name="allowSoleDeviceFallback">
    /// Whether to fall back to the only paired phone when nothing else matches. Pass false when
    /// <paramref name="nameContains"/> came from a caller rather than the daemon's own default:
    /// somebody who names a device is disambiguating, and answering with a different device is
    /// worse than answering with nothing.
    /// </param>
    public static BluetoothEndpointRecord? Select(
        IReadOnlyList<BluetoothEndpointRecord> endpoints,
        IReadOnlyList<BluetoothLeDeviceRecord> leDevices,
        string? deviceId,
        string? nameContains,
        bool allowSoleDeviceFallback)
    {
        var classicEndpoints = endpoints
            .Where(endpoint => string.Equals(endpoint.Transport, ClassicTransport, StringComparison.OrdinalIgnoreCase))
            .ToArray();

        if (!string.IsNullOrWhiteSpace(deviceId))
        {
            return classicEndpoints.FirstOrDefault(
                endpoint => string.Equals(endpoint.Id, deviceId, StringComparison.OrdinalIgnoreCase));
        }

        var matched = SelectByName(classicEndpoints, nameContains)
            ?? SelectByLeContainer(classicEndpoints, leDevices, nameContains);
        if (matched is not null)
        {
            return matched;
        }

        return allowSoleDeviceFallback ? SelectSolePairedPhone(classicEndpoints) : null;
    }

    private static BluetoothEndpointRecord? SelectByName(
        IReadOnlyList<BluetoothEndpointRecord> classicEndpoints,
        string? nameContains)
    {
        return classicEndpoints
            .Where(
                endpoint => string.IsNullOrWhiteSpace(nameContains)
                    || endpoint.Name.Contains(nameContains, StringComparison.OrdinalIgnoreCase))
            .OrderByDescending(endpoint => ScoreEndpoint(endpoint, nameContains))
            .ThenBy(endpoint => endpoint.Name, StringComparer.OrdinalIgnoreCase)
            .FirstOrDefault();
    }

    /// <summary>
    /// Correlates through the container ID Windows assigns to both endpoints of one physical
    /// device: find the LE devices the name filter does match, then take the classic endpoint
    /// sharing a container with one of them.
    /// </summary>
    private static BluetoothEndpointRecord? SelectByLeContainer(
        IReadOnlyList<BluetoothEndpointRecord> classicEndpoints,
        IReadOnlyList<BluetoothLeDeviceRecord> leDevices,
        string? nameContains)
    {
        if (string.IsNullOrWhiteSpace(nameContains))
        {
            return null;
        }

        // Rank each candidate container by how much the LE side is worth trusting: a paired,
        // connected record is a better correlation source than a stale advertisement that merely
        // happens to share a name.
        var containers = leDevices
            .Where(
                device => !string.IsNullOrWhiteSpace(device.ContainerId)
                    && device.Name.Contains(nameContains, StringComparison.OrdinalIgnoreCase))
            .GroupBy(device => device.ContainerId!, StringComparer.OrdinalIgnoreCase)
            .Select(group => new { ContainerId = group.Key, Trust = group.Max(ScoreLeTrust) })
            // Only containers that actually have a classic endpoint can win, so one without an
            // endpoint must not create a phantom tie below.
            .Where(
                candidate => classicEndpoints.Any(
                    endpoint => string.Equals(
                        endpoint.ContainerId,
                        candidate.ContainerId,
                        StringComparison.OrdinalIgnoreCase)))
            .OrderByDescending(candidate => candidate.Trust)
            .ToArray();

        if (containers.Length == 0)
        {
            return null;
        }

        // Two equally trustworthy phones both answer the filter. Guessing would silently sync the
        // wrong one, and the tiebreak would be a vendor codename the user has never seen -- so
        // refuse and let them disambiguate, the same posture as SelectSolePairedPhone. A stale or
        // unpaired record loses on trust instead of forcing this refusal.
        if (containers.Length > 1 && containers[0].Trust == containers[1].Trust)
        {
            return null;
        }

        var winner = containers[0].ContainerId;
        return classicEndpoints
            .Where(endpoint => string.Equals(endpoint.ContainerId, winner, StringComparison.OrdinalIgnoreCase))
            // Scoring against nameContains would be meaningless here: the premise is that the
            // classic endpoint's name does not match the filter.
            .OrderByDescending(endpoint => ScoreEndpoint(endpoint, nameContains: null))
            .ThenBy(endpoint => endpoint.Name, StringComparer.OrdinalIgnoreCase)
            .FirstOrDefault();
    }

    /// <summary>How much a given LE record is worth trusting as a correlation source.</summary>
    private static int ScoreLeTrust(BluetoothLeDeviceRecord device)
    {
        return (device.IsPaired ? 2 : 0) + (device.IsConnected == true ? 1 : 0);
    }

    /// <summary>
    /// Last resort: if exactly one paired classic endpoint identifies itself as a phone, it is
    /// unambiguous regardless of what it is called. Ambiguity is left unresolved rather than
    /// guessed at, so a second phone means the user must disambiguate.
    /// </summary>
    private static BluetoothEndpointRecord? SelectSolePairedPhone(
        IReadOnlyList<BluetoothEndpointRecord> classicEndpoints)
    {
        var phones = classicEndpoints
            .Where(
                endpoint => endpoint.IsPaired
                    && string.Equals(endpoint.Category, PhoneCategory, StringComparison.OrdinalIgnoreCase))
            .ToArray();

        return phones.Length == 1 ? phones[0] : null;
    }

    private static int ScoreEndpoint(BluetoothEndpointRecord endpoint, string? nameContains)
    {
        var score = 0;

        if (endpoint.IsConnected == true)
        {
            score += 10;
        }

        if (endpoint.IsPresent == true)
        {
            score += 5;
        }

        if (!string.IsNullOrWhiteSpace(nameContains))
        {
            if (string.Equals(endpoint.Name, nameContains, StringComparison.OrdinalIgnoreCase))
            {
                score += 25;
            }
            else if (endpoint.Name.Contains(nameContains, StringComparison.OrdinalIgnoreCase))
            {
                score += 12;
            }
        }
        else if (endpoint.Name.Contains("iphone", StringComparison.OrdinalIgnoreCase))
        {
            score += 8;
        }

        return score;
    }
}
