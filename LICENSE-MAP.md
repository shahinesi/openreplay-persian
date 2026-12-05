# License Map (Fork)

This repository is a fork of [openreplay/openreplay](https://github.com/openreplay/openreplay) with local modifications.
The license of upstream code is **not changed** by this fork. Upstream copyright notices and license files remain in effect.

## By directory

| Path | License | Notes |
|---|---|---|
| Most of the repository (default) | AGPL-3.0-only | See [LICENSE](./LICENSE). Network use of a modified version requires offering the corresponding source to users of that service (AGPLv3 section 13). |
| `ee/` | OpenReplay Enterprise License (commercial) | See [ee/LICENSE.md](./ee/LICENSE.md). Requires a commercial agreement with OpenReplay. Do not use/ship EE features without a valid license. |
| `assist/` | Elastic License 2.0 (ELv2) | See [assist/ELASTIC-LICENSE-2.0.txt](./assist/ELASTIC-LICENSE-2.0.txt) and `assist/package.json`. ELv2 allows internal use and modification but does **not** allow providing the software as a managed service to third parties, among other limits. |
| `sourcemapreader/` | Elastic License 2.0 (ELv2) | See `sourcemapreader/package.json`. |
| `tracker/` packages (most) | MIT | See per-package `LICENSE` / `package.json` files. |
| `frontend/` | Apache-2.0 (per `frontend/package.json`) | Also subject to repo-level notices where applicable. |
| `mcp_app/` | MIT | See [mcp_app/LICENSE.md](./mcp_app/LICENSE.md). |
| `sourcemap-uploader/`, `networkProxy/`, `mobs/`, other MIT-marked dirs | MIT | See the `LICENSE` file in each directory. |
| Third-party vendored code | Original upstream license | See [third-party.md](./third-party.md) and upstream notices. |

When a directory contains its own `LICENSE`/`LICENSE.md` file, that file governs that directory.

## Your own original code

New, original code that you author (not derived from upstream files) may be licensed by you under a license of your choice (including MIT) **if you keep it clearly separated** (for example in a new top-level directory such as `shahrman/` or `proprietary/`).

- Mark new files you own with your own copyright and license header.
- Do **not** remove or replace upstream copyright/license notices.
- Modifications to existing AGPL/ELv2/other upstream files remain subject to the upstream license of those files.
- If you distribute or offer a modified AGPL-covered service to users over a network, you must provide those users access to the Corresponding Source of the modified AGPL-covered parts.

## Practical notes

- Using AGPL code internally (private/self-hosted, not offered to third parties) does not by itself trigger AGPL source-distribution obligations.
- "Private GitHub repo" does not change license obligations; distribution/access terms do.
- For commercial/production decisions, get advice from a qualified software-licensing lawyer.
