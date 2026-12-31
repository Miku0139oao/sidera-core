# Notices

Sidera Core is an independent derivative of sing-box. It uses a distinct name
and does not imply endorsement by or association with SagerNet or the sing-box
project.

The original sing-box copyright and license text are preserved in `LICENSE`.
Substantial portions of the initial codebase are Copyright (C) 2022 by
nekohasekai and contributors.

Selected VLESS Encryption functionality is adapted from Xray-core revision
`6e3322d219140a025285ded1114fe17a5edb74d8`. The adapted files under
`protocol/vless/xrayencryption/` retain their MPL-2.0 notices. The corresponding
MPL-2.0 text is redistributed in `release/licenses/MPL-2.0.txt`; source form is
available in this repository at the same paths.

Full-profile binaries can include the JA3 parser (BSD-3-Clause). Windows
binaries can embed WinDivert driver assets (LGPL-3.0-or-later or GPL-2.0, at the
recipient's option under WinDivert's terms). Exact redistributed texts are in
`release/licenses/`. Binary archives must include this notice, `UPSTREAM.md`,
and that directory in addition to the project `LICENSE`.

Other third-party dependencies remain under their respective licenses.

The Tsubasa v2 client transport under `transport/tsubasa/` is ported from
Miku0139oao/aster-core (https://github.com/Miku0139oao/aster-core, GPL-3.0),
which independently implements the Tsubasa wire protocol described in
`PROTOCOL.md` (https://github.com/AFK-in-RL/tsubasa/blob/v1.310.34/PROTOCOL.md).
The `packet.go` and `packet_test.go` files keep Sidera Core's `sing` packet
connection integration. The Tsubasa v2 server transport (`transport/tsubasa/server.go`)
and inbound (`protocol/tsubasa/inbound.go`) are independently implemented under GPL-3.0.
