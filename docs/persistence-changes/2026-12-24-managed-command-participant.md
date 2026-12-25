---
description: "Records a persistence type transition and its compatibility acknowledgement."
kind: persistence-change
---

# 2026-12-24-managed-command-participant

English | [中文](2026-12-24-managed-command-participant.zh.md)

## Summary

Adds required version-one direct-child participant records with reserved, bound, child-ended and returned phases to the opt-in managed root journal.

## Table of Contents

- [Declaration](#declaration)
- [Compatibility](#compatibility)
- [Verification](#verification)
- [Dev Note](#dev-note)

<a id="declaration"></a>
## Declaration

```yaml persistence-change
schemaVersion: 1
id: 2026-12-24-managed-command-participant
baseline: false
changes:
  - root: "event:managed-command/participant"
    previous: null
    after: "c73db8f60637a9d482240687241543017fea32ebe7216cec66ff6ae3024fd21d"
    decision: same-version
```

<a id="compatibility"></a>
## Compatibility

Existing managed-command/record bytes remain unchanged. Current V4 readers recognize the new required managed-command/participant discriminator; older known-type sets refuse it rather than ignoring child accounting. No physical codec or historical format changes. Root-only defaults remain. Recovery requires normally restored exact child writers, verified returned evidence and actual activation settlement; an incomplete participant never grants a new command.

<a id="verification"></a>
## Verification

Qualified Node tests cover ledger/journal cases including a dedicated old-known-set refusal; actual none/zstd Agent and child restoration, held and rejected ACKs, final manager completion, exact restore markers, changed tails and shared predecode limits are exercised separately. No runtime/provider qualification is claimed.

<a id="dev-note"></a>
## Dev Note

None.
