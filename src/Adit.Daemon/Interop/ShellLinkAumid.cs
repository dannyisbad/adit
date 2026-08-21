using System.Runtime.InteropServices;
using System.Runtime.Versioning;

namespace Adit.Daemon.Interop;

/// <summary>
/// Creates the Start Menu shortcut that Windows requires before an unpackaged process is
/// allowed to raise toasts under its own AppUserModelID. The shortcut is never launched by
/// Adit; the shell only reads the System.AppUserModel.ID property off it to attribute toasts
/// and to list the app under Settings > Notifications.
/// </summary>
[SupportedOSPlatform("windows")]
internal static class ShellLinkAumid
{
    // System.AppUserModel.ID, PKEY {9F4C2855-9F79-4B39-A8D0-E1D42DE1D5F3} property 5.
    private static readonly Guid AppUserModelIdFormatId = new("9F4C2855-9F79-4B39-A8D0-E1D42DE1D5F3");
    private const uint AppUserModelIdPropertyId = 5;
    private const ushort VT_LPWSTR = 31;

    private static readonly Guid ShellLinkClsid = new("00021401-0000-0000-C000-000000000046");

    public static void CreateShortcut(
        string shortcutPath,
        string targetPath,
        string arguments,
        string aumid,
        string description)
    {
        var directory = Path.GetDirectoryName(shortcutPath);
        if (!string.IsNullOrEmpty(directory))
        {
            Directory.CreateDirectory(directory);
        }

        var shellLinkType = Type.GetTypeFromCLSID(ShellLinkClsid)
            ?? throw new InvalidOperationException("The ShellLink COM class is unavailable.");
        var link = (IShellLinkW)(Activator.CreateInstance(shellLinkType)
            ?? throw new InvalidOperationException("Could not create a ShellLink instance."));
        try
        {
            link.SetPath(targetPath);
            link.SetArguments(arguments);
            link.SetDescription(description);

            var workingDirectory = Path.GetDirectoryName(targetPath);
            if (!string.IsNullOrEmpty(workingDirectory))
            {
                link.SetWorkingDirectory(workingDirectory);
            }

            var store = (IPropertyStore)link;
            var key = new PropertyKey(AppUserModelIdFormatId, AppUserModelIdPropertyId);
            var value = default(PropVariant);
            try
            {
                value.Vt = VT_LPWSTR;
                value.PointerValue = Marshal.StringToCoTaskMemUni(aumid);
                store.SetValue(ref key, ref value);
                store.Commit();
            }
            finally
            {
                PropVariantClear(ref value);
            }

            ((IPersistFile)link).Save(shortcutPath, true);
        }
        finally
        {
            Marshal.FinalReleaseComObject(link);
        }
    }

    [DllImport("ole32.dll")]
    private static extern int PropVariantClear(ref PropVariant pvar);

    [ComImport]
    [Guid("000214F9-0000-0000-C000-000000000046")]
    [InterfaceType(ComInterfaceType.InterfaceIsIUnknown)]
    private interface IShellLinkW
    {
        void GetPath(
            [MarshalAs(UnmanagedType.LPWStr)] System.Text.StringBuilder pszFile,
            int cch,
            IntPtr pfd,
            uint fFlags);

        void GetIDList(out IntPtr ppidl);

        void SetIDList(IntPtr pidl);

        void GetDescription(
            [MarshalAs(UnmanagedType.LPWStr)] System.Text.StringBuilder pszName,
            int cch);

        void SetDescription([MarshalAs(UnmanagedType.LPWStr)] string pszName);

        void GetWorkingDirectory(
            [MarshalAs(UnmanagedType.LPWStr)] System.Text.StringBuilder pszDir,
            int cch);

        void SetWorkingDirectory([MarshalAs(UnmanagedType.LPWStr)] string pszDir);

        void GetArguments(
            [MarshalAs(UnmanagedType.LPWStr)] System.Text.StringBuilder pszArgs,
            int cch);

        void SetArguments([MarshalAs(UnmanagedType.LPWStr)] string pszArgs);

        void GetHotkey(out short pwHotkey);

        void SetHotkey(short wHotkey);

        void GetShowCmd(out int piShowCmd);

        void SetShowCmd(int iShowCmd);

        void GetIconLocation(
            [MarshalAs(UnmanagedType.LPWStr)] System.Text.StringBuilder pszIconPath,
            int cch,
            out int piIcon);

        void SetIconLocation([MarshalAs(UnmanagedType.LPWStr)] string pszIconPath, int iIcon);

        void SetRelativePath([MarshalAs(UnmanagedType.LPWStr)] string pszPathRel, uint dwReserved);

        void Resolve(IntPtr hwnd, uint fFlags);

        void SetPath([MarshalAs(UnmanagedType.LPWStr)] string pszFile);
    }

    [ComImport]
    [Guid("886d8eeb-8cf2-4446-8d02-cdba1dbdcf99")]
    [InterfaceType(ComInterfaceType.InterfaceIsIUnknown)]
    private interface IPropertyStore
    {
        void GetCount(out uint cProps);

        void GetAt(uint iProp, out PropertyKey pkey);

        void GetValue(ref PropertyKey key, out PropVariant pv);

        void SetValue(ref PropertyKey key, ref PropVariant pv);

        void Commit();
    }

    [ComImport]
    [Guid("0000010b-0000-0000-C000-000000000046")]
    [InterfaceType(ComInterfaceType.InterfaceIsIUnknown)]
    private interface IPersistFile
    {
        void GetClassID(out Guid pClassID);

        [PreserveSig]
        int IsDirty();

        void Load([MarshalAs(UnmanagedType.LPWStr)] string pszFileName, uint dwMode);

        void Save(
            [MarshalAs(UnmanagedType.LPWStr)] string? pszFileName,
            [MarshalAs(UnmanagedType.Bool)] bool fRemember);

        void SaveCompleted([MarshalAs(UnmanagedType.LPWStr)] string pszFileName);

        // GetCurFile is deliberately omitted. Its real signature takes an out-pointer the callee
        // allocates, not a caller buffer, so the obvious StringBuilder declaration corrupts memory
        // if anyone ever calls it. Nothing here needs it, and the vtable slot is last.
    }

    [StructLayout(LayoutKind.Sequential, Pack = 4)]
    private struct PropertyKey(Guid formatId, uint propertyId)
    {
        public Guid FormatId = formatId;
        public uint PropertyId = propertyId;
    }

    // Matches PROPVARIANT: a 2-byte discriminant, six reserved bytes, then a pointer-sized
    // union. The trailing field pads the struct out to the full 24 bytes on x64.
    [StructLayout(LayoutKind.Sequential)]
    private struct PropVariant
    {
        public ushort Vt;
        private readonly ushort reserved1;
        private readonly ushort reserved2;
        private readonly ushort reserved3;
        public IntPtr PointerValue;
        private readonly IntPtr padding;
    }
}
