# Connecting to a Windows agent

Only the remote agent needs an inbound TCP listener. Direct uses a local
port to the guardian. Local Independent uses a named pipe on Windows.
You can use both without opening a network port for Sub.

For remote execution, the controller connects to the address and port
configured for `sub-agent.exe`. Windows checks network policy before
the agent can verify the client. The agent then uses mutual TLS and its
[authorization policy](remote-agent.md). Keep both protections in place.

## Choose the route

| Controller | Address to test | What success establishes |
|---|---|---|
| Windows on the execution host | A loopback listener on 127.0.0.1 | The local client can reach the agent. External reachability is still unknown. |
| WSL 2 using NAT | The Windows gateway on the WSL interface | The guest can use that interface and the Windows inbound policy permits the connection. |
| WSL 2 using mirrored networking | Try 127.0.0.1 with a loopback listener | The mirrored local path works for that installation. |
| Another host | A designated service address reachable from the controller | The tested network route and source are allowed. |

For NAT, run `ip route show default` in WSL to find the gateway and
`ip route get <gateway>` to identify the guest source address. Recheck
after network changes. A Windows listener bound only to 127.0.0.1 cannot
accept traffic addressed to the gateway. Use a specific reachable address
for the test. Keep the TLS host ID consistent with the certificate even if
the route uses an IP address. See [Microsoft’s WSL networking guide](https://learn.microsoft.com/en-us/windows/wsl/networking).

## Install and upgrade

Use a stable, access-controlled installation directory. Verify the publisher
and deployed hashes according to your deployment policy. Signing helps
identify the binary. It does not grant permission to accept inbound TCP.
Development builds can move when the toolchain or signing cache changes.
An application rule for an old executable path will miss the new one.

Have the administrator approve the actual executable, inbound TCP port,
local address, intended interface, network profile and controller source
addresses. Prefer a fixed service port. Avoid a general port exception,
a rule for the shell, or disabling the firewall. No UDP rule is needed.
On a managed device, ask which central policy applies before adding local
rules. Local exceptions can be ignored.

Windows may prompt on the first connection. Declining or dismissing it can
create persistent blocks. Microsoft also documents that a non-administrator
can receive a prompt that creates block rules regardless of the choice.
An overlapping explicit block outranks an allow. Ask the policy owner to
review the exact conflict. A second allow alone will not fix it.
See [Windows Firewall rules](https://learn.microsoft.com/en-us/windows/security/operating-system-security/network-security/windows-firewall/rules).

After an upgrade, verify the path, signature, pinned profiles, service
identity and rules. Test from an authorized controller. Remove obsolete
exceptions owned by the deployment after retiring the old installation.

## Diagnose a timeout

1. Confirm that the agent reported a listening address. Match its port to
   the owning process. Substitute your actual port in these read-only
   PowerShell checks on the execution host.

   ```powershell
   $listener = Get-NetTCPConnection -State Listen -LocalPort 9443
   $listener | Select-Object LocalAddress, LocalPort, OwningProcess
   $app = (Get-Process -Id $listener.OwningProcess).Path
   Get-AuthenticodeSignature -FilePath $app
   Get-NetConnectionProfile
   Get-NetFirewallProfile -PolicyStore ActiveStore
   $rules = Get-NetFirewallApplicationFilter -PolicyStore ActiveStore |
     Where-Object Program -eq $app | Get-NetFirewallRule
   $rules | Format-Table Name, Enabled, Direction, Action, Profile
   $rules | Get-NetFirewallPortFilter
   $rules | Get-NetFirewallAddressFilter
   ```

   Select the specific listener if several share the port. Policy queries
   may require administrator access. This lists program rules only. Also
   review general blocks, interface restrictions and centrally managed rules.

2. Try the same agent locally, then from the intended controller. A working
   PowerShell listener tests a different program. A timeout can also mean
   the route, bind address, upstream policy or client egress is wrong.
3. Once TCP connects, check the expected DNS name, trust chains, client
   certificate and ALPN. A certificate rejection proves the connection
   reached a TLS peer. Keep verification enabled.
4. Verify the allowed principal, namespace and profile with an authenticated
   request. Confirm that an unauthorized identity fails. If a request may
   have reached the agent, [reconcile the original operation](https://github.com/nshkrdotcom/sub/blob/main/core/sub_ind_core/guides/recovery.md)
   before submitting another launch.
