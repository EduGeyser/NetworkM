# How the Xbox signaling service behaves

This document records how Microsoft's JSON-RPC signaling service treats the
sockets and messages of its players, as observed from outside.
`NetherNetXboxRpcSignaling` is built on these observations. What game clients do
on this path is covered in
[client-behavior.md](client-behavior.md#reaching-xbox-signaling). The service
can change without notice, so treat each statement as true for the date given
with it.

Sources:

- **Captured**: frames and requests exchanged with the live service by
  RpcProbe, a test tool that sends the same frames NetworkM sends. On
  2026-11-08 it was signed in with an anonymous PlayFab identity and with an
  Xbox account. The numbers in parentheses refer to its steps. On 2026-11-11
  test players with anonymous PlayFab identities connected to a specific
  regional host, and a second identity sent them signals through every region.
- **Measured**: DNS lookups and connection tables.
- **Reported**: observed by someone else and not verified here.

## Addressing and delivery

How the service treats the messages sent through it (Captured, 2026-11-08):

- **Players are addressed by pmid**, the GUID in the `pmid` claim of their
  MCToken (36 characters, lower case). `toPlayerId` must be a GUID: an 18-digit
  network ID gets `-32602`, "Deserializing JSON-RPC argument ... to type
  System.Guid failed", and so does an empty or missing `toPlayerId` (2.2, 4.1,
  4.2).
- **A pmid nobody registered** gets `-32000` "Player not registered with the
  service." with `data.Code` `MissingOrExpiredIdentity` in the same error (2.1).
  Both name the target: the sender's own token never shows up as an RPC error.
  No token, a token with an altered signature and an expired token all get HTTP
  401 at the WebSocket upgrade, body
  `{"namespace":"ServiceRuntime","code":"Unauthorized",...}` (5.1 to 5.3).
- **A player who is registered but offline**: the send succeeds
  (`result: null`), and within seconds the sender gets a
  `Signaling_ReceiveMessage_v1_0` "From" that player whose `Message` is
  `{"Code":2,"Message":"Message to player could not be delivered."}` and whose
  `Id` is the original `messageId` (3.4 and 3.5, 5 s and 60 s after the player
  left).
- **The service does not look inside `message`**: text that is not JSON is
  delivered as it is (4.3). So any message to an offline player brings the
  notice, a delivery receipt included: a receipt that answered the notice of 3.5
  got a notice of its own about 0.1 s later (3.6 and 3.7). A host that
  acknowledges every message would trade receipts and notices with the service
  for as long as it remembers the player; NetworkM acknowledges only WebRTC
  signals.

## Regions

The service runs one host per region. A player's socket is connected to one of
them. A signal sent through any region reaches that socket.

The observations in this section and the next two are from 2026-11-11. On that
day, joins to a server that reported healthy signaling failed from some
networks only. Retail clients showed `InitialConnection-102` with the codeword
"Door", and Education clients showed their generic error screen.

- **Seven regional hosts.** `signal-<region>.franchise.minecraft-services.net`
  exists for `northeurope`, `westeurope`, `eastus2`, `westus2`, `brazilsouth`,
  `eastasia` and `centralindia`. Each has one A record and no AAAA record.
  `signal-southcentralus` also resolves, but it responds with `404` (Measured).
- **The `signaling-tm-<region>` names.** Each one is a CNAME to its own Traffic
  Manager profile, `mcssignalprod<region>tm.trafficmanager.net`. For North and
  West Europe, that profile returned `signal-<region>` in every lookup. It
  isn't known when such a profile returns a different region (Measured).
- **The generic host name changes region.**
  `signal.franchise.minecraft-services.net` is a CNAME to
  `mcssignalprod.trafficmanager.net`, which returns one regional host per
  lookup. The result depends on the resolver. On one PC the system resolver
  got North Europe in 12 of 12 lookups, while a public resolver got West
  Europe. The result also varies for a single resolver. In two runs of lookups
  30 s apart, one server got North Europe 18 times and East US 2 twice. A
  resolver can serve several lookups from one cached answer, so these counts
  aren't a rate (Measured).
- **The services that return a host change region too.** Both the
  configuration service and the discovery document return a
  `signaling-tm-<region>` address
  ([how a client queries them](client-behavior.md#reaching-xbox-signaling)).
  In 12 requests within one minute from one PC, the configuration service
  returned North Europe 8 times and West Europe 4 times, always with
  `pingFrequency` `00:00:48`. In one run of 8 requests from the same PC, the
  `signaling` entry of the discovery document contained North Europe twice and
  West Europe 6 times (Captured).
- **The discovery response didn't depend on the requested version.** Eight
  version strings, some real and some invented, each returned 40 service
  entries with the same `signaling-afd` address. An empty version returned
  `404` (Captured). On 2026-11-20 the same was true for 17 versions requested
  as `MinecraftPE` (from 0.14.0 up to the invented 1.30.0 and 2.0.0), for 7
  versions requested as `MinecraftEdu`, and for an invented application name.
  Each of those responses had 41 entries and the same address (Captured).
- **A new socket is reachable from every region within seconds.** A test
  player opened a new socket in one region. Signals sent through each of the
  seven regions 3 s later all arrived (Captured).

## Idle and stale connections

- **The service drops a socket that sends no requests.** About 120 s after a
  socket's last JSON-RPC request, the service closed the connection without a
  close frame, which a Java client reports as close code 1006. WebSocket pings
  every 15 s didn't prevent this. Afterwards the socket's own region responded
  "Player not registered" for that player. Another region accepted signals for
  the player, but they never arrived and no notice came back (Captured).
- **An old connection that the service still holds receives some of the
  signals.** When a player opened a new socket while its old one stayed open
  and silent, some signals went to the old socket until the service dropped
  it, up to about 2 minutes later (Captured).

## Reconnecting in a different region

- **It can leave some regions unable to reach the player.** A test player
  reconnected without a pause and alternated between West and North Europe.
  2 of 24 moves left it unreachable from some regions. The two failures
  followed each other, and both came after a clean close. None of the 12 moves
  in which the old socket was dropped without a close frame failed. After the
  first failed move, from West to North Europe, West Europe responded `-32000`
  "Player not registered with the service." 5 s and 25 s later, while the six
  other regions delivered. After the second, back to West Europe, North and
  West Europe delivered, but the five other regions accepted signals that
  never arrived and sent no notice (Captured).
- **Reconnects within one region never showed this.** About 50 of them were
  tested (Captured):
  - a socket dropped without a close frame and replaced 1 s later, observed
    for 245 s from two regions
  - a socket closed or dropped and replaced 1 s later, observed for 400 s from
    every region
  - repeated reconnects with no pause and with a 1 s pause, after a close and
    after a drop
  - NetworkM's own `reconnect()`, once and twice in a row
  - a busy socket observed for 110 minutes from two regions
- **The affected server.** Only North Europe, where the server was connected,
  delivered signals to it (26 of 26 sockets). Each of the other six regions
  returned "Player not registered" (12 of 12) (Captured).
- **The player can't detect this on its own socket.** `System_Ping` is still
  answered. A message the player sends to its own pmid also comes back,
  because it travels through the region that holds the socket.
- **A new socket can repair it.** After the server's first reconnect, North
  and West Europe delivered, but the five other regions accepted signals that
  never arrived. After its second reconnect, all seven regions delivered
  (Captured).

## Signing in

The socket needs one thing from sign-in, the MCToken, which is sent as the
`Authorization` header of the upgrade request. The tokens issued to the probe
were valid for 4 hours (Captured, 2026-11-11).

- **Frequent sign-ins are rejected.** `session/start` on
  `authorization.franchise.minecraft-services.net` responds `429` "Token cannot
  be exchanged within the limited timeframe." when one identity signs in many
  times within a few minutes (Captured, 2026-11-11). NetworkM asks its
  `TokenSupplier` before every connection attempt, so a supplier must reuse its
  token until the token is close to expiring or the service rejects it.

## What NetworkM does with this

NetworkM looks up its host once (`XboxServiceLocator`). It requests the
discovery document and reads the address of the configuration service from the
`signaling-afd` entry. The configuration service returns a regional WebSocket
URL and a `System_Ping` interval.

NetworkM keeps using that host for every later socket, so that a reconnect
doesn't move an active registration to another region. It gives up on the host
when the host hasn't provided a connection that lasted at least a minute for
three minutes, counted from the first failure. A failed attempt counts as a
failure, and so does a connection that is lost within its first minute. A
rejected token doesn't count, and neither does a socket that is replaced on
request. NetworkM then looks up a host again on the next attempt.

A host whose connections each last a minute is never given up. That includes
connections NetworkM closes itself because the service stopped answering, for
example after two unanswered `System_Ping` requests, which takes about two
minutes per socket.

The three minutes are meant to give the service time to drop the old socket,
which it did after about 120 s in the test above. They're a threshold for
giving up on a host, not a guarantee, because a connection that failed after
its WebSocket upgrade was open more recently.

If the discovery request fails, NetworkM uses its built-in address for the
configuration service. If the configuration request fails, NetworkM uses the
regional host from the `signaling` entry of the discovery document and keeps
it. If neither is available, NetworkM connects that attempt to
`signal.franchise.minecraft-services.net` and looks up a host again on the next
attempt.

A lookup runs in the background, and only one runs at a time. An attempt waits
for it, but only for the time the attempt has left after 10 seconds are set
aside for the socket. When that time runs out, the attempt connects to the
generic host name. The lookup still finishes, so a host it finds is kept for
the next attempt. After a lookup that found no regional host, attempts don't
wait for the next one. Each attempt connects to the generic host name at once
while a new lookup runs.

A socket that connected to the generic host name stays connected when a lookup
finds a host afterwards. The next socket goes to that host. NetworkM doesn't
know which region the generic name resolved to, so this one reconnect can move
the registration to another region.

NetworkM never keeps the generic host name, even when a service returns it,
because DNS resolves it to varying regions. If the configuration service
returns the generic name while the discovery document has a regional host,
NetworkM uses the regional host.

`System_Ping` is sent at the interval the configuration service returned most
recently, or every 48 s if it has never returned one. A socket keeps the
interval that was known when it connected. NetworkM ignores an
interval outside 5 s to 90 s, which keeps it below the roughly 120 s after
which the service drops a silent socket.

The discovery request uses a fixed build string, `MinecraftPE/builds/1.26.66`.
`MinecraftPE` is the retail application. 1.26.66 was the newest retail version
on 2026-11-20. Every non-empty version string that was tested returned the
same configuration service address, including invented versions, so the value
doesn't need to follow new releases.

With the host kept, NetworkM's own class reconnected 9 times against the live
service. All seven regions delivered after each reconnect (Captured,
2026-11-11 to 2026-11-21).
