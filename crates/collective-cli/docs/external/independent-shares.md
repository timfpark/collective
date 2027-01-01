# Withdraw photos without interrupting the blog

Use three **disposable test accounts** on one Linux or macOS machine:
source, owner and visitor. Use the same [preview](./README.md) in each.
Changing the home directory alone does **not** isolate sessions. Start
only if `collective status` says `Stopped` in each account. Use no real
files. Anyone here can read these snapshots and keep copies.

## Prepare four different snapshots

In a fresh folder in both the source and owner accounts, create `blog`
and `photos`. Put just these two files in each directory. End every
value with one newline.

| File | Source | Owner |
| --- | --- | --- |
| `blog/index` | `Reader blog` | `Local blog` |
| `photos/index` | `Reader album` | `Local album` |
| `blog/credit` and `photos/credit` | `Same credit` | `Same credit` |

In the owner account only, make an `extra` directory with the same
`credit` file and an `index` containing `Never approved` and a newline.

**Source:** Run `collective share photos`. Review the files, root
identifier and audience. Type `y` and keep that terminal open. In a
second shell run `collective share blog` and confirm separately. Give
the owner both complete public links. Use only the printed numeric
loopback addresses.

## Compare what you read with what you offer

Run once without a host. Repeat with `collective host` running in
another owner terminal **before** the first join.

1. **Owner:** Run `collective join '<source-blog-link>'`. Without a host,
   enter `join <source-photos-link>` at `[/] reader>` without quotes and
   keep it open. With a host, run `collective join '<source-photos-link>'`
   in the shell. Use a shell for all remaining commands.
2. Run `collective open blog/index` and `collective open photos/index`.
   Expect the two **Reader** lines. Check each `VERIFIED` root on standard
   error against its source link. `collective status` should show two
   readers, no listener and 0 B donated.
3. Run `collective share photos`, then `collective share blog`. Review
   and approve each local snapshot separately. Without a host, keep the
   first share terminal open and use another shell for the second.
   Compare `collective ls`, `collective shares` and
   `collective status --verbose`. `collective link photos` needs a role
   (exit `1`).
   `collective link --share photos` and `collective link --share blog`
   must repeat the two **owner** links exactly. Give those to the visitor.
4. **Visitor:** Run `collective open '<owner-photos-link>' index` and
   `collective open '<owner-blog-link>' index`. Expect only the matching
   **Local** line on standard output. Check the full roots again. Repeat
   with `credit` instead of `index`. Both should print `Same credit`.
5. **Owner:** Try `collective share extra` and answer `n`.
   Try again, leave the question open and run `collective unshare extra`
   from another shell. The waiting client loses its confirmation. Check
   `collective status` before continuing. Try
   `collective share --as extra missing` with no such directory.
   None of the three clients should print a link (exit `1`).
   Both original offers must still work.
6. Run `collective unshare photos`. **Visitor:** Immediately repeat both
   one-shot `index` reads. Expect no bytes for photos (exit `4`) and the
   original blog. **Owner:** Both joined reads should still work. Change
   the local `photos/index` to `New album`, then review and confirm
   `collective share photos` again. Have the visitor check the new link.
7. **Owner:** Run `collective leave photos`. `collective open photos/index` now
   reports `Not joined` (exit `1`), but the visitor can still read the
   new album. Withdraw `photos`, then `blog`, by name. The last listener
   closes. The blog reader remains. Run `collective stop`, start a fresh
   host and check that `ls` and `shares` are empty. Stop it too.

Repeat with both offers active. Interrupt the **first share terminal**
instead of withdrawing: both offers end, not the separate reader.
Interrupting the **host** ends both roles. Compare with `collective stop`,
which ends both roles in either mode. Stop the source separately. If
ownership is uncertain, stop the exercise and
[check the owning terminal](./README.md#after-a-crash). Never treat a
lost reply as proof of withdrawal.

## What to record

Keep each account's actions separate. For example, receiving two links,
joining twice and opening both pages costs six actions. Offering two
directories costs two commands and two confirmations. Count installation,
setup, host starts, extra transfers, checks, failures and retries too.
Record exit codes, exact file output and root matches separately.

For these small files, each join requests one root and the first joined
`index` read requests one file. A cached repeat needs neither. Each
successful visitor `open` starts over with two requests. Watch the serving terminal's
`Peer read:` lines. Local inventory, status and link lookup need none.
Compare reader slots, cache bytes, share slots, distinct serving bytes
and listening addresses in `status --verbose`. The shared credit costs
space once in the serving store but needs permission on each listener.

This is a rehearsal, not a timed trial. The [process checks](../internal/README.md#two-readers-and-two-offers)
also test transfers in progress. For a later uncoached trial, ask people
to predict what survives each action **before** checking. Record mistakes,
assistance and whether they distinguish an existing copy from a fresh
download. Don't infer understanding or human times from the script.

For machine costs, use the separate [independent-share experiment](../../../collective-sim-cli/docs/external/share-experiment.md).
It uses synthetic folders, isolated foreground hosts and a non-default
build. It does not measure people or change the four-share limit.
