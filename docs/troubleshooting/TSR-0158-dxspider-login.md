# TSR-0158 - DXSpider link falls back to traditional startup

Status: Monitoring
Date Opened: 2026-12-15
Date Resolved: n/a
Owner: Peering maintainer
Technical Area: peer
Trigger Source: Operator report
Led To ADR(s): ADR-0417, ADR-0431

## RCA Summary

- What happened: A direct DXSpider link came up without PC92.
- Why: In reproduction, DXSpider sent its prompt without a newline. GoCluster
  treated the combined prompt and PC18 as text and missed the capability.
- What fixed it: Recognize the exact prompts on this outbound startup path
  and answer an outstanding empty-password challenge once.
- How we know: Both pinned receivers timed out waiting for the first reply
  before the fix and negotiated PC9x afterward.
- Operator/support answer: Check the direct link after a new login. A spot
  arriving through a different node does not establish this link's mode.

## Triggering Request

- Request date: 2026-12-15
- Request summary: Investigate missing GoCluster identification on DXSpider.
- Request reference (chat/issue/link): Operator chat about missing PC92 K.

## Symptoms and Impact

The direct link was up with a blank PC92? column in DXSpider `links`.
The remote collector had no recent K. An empty filtered debug stream
alone cannot establish what crossed the wire.

## Timeline

1. 2026-12-15 01:18:36 UTC - DXSpider began login.
2. 2026-12-15 01:19:59 UTC - DXSpider logged `send_local_config: traditional`.
3. 2026-12-15 19:05 UTC - The operator checked the established link.

## Hypotheses and Tests

1. Disabled PC9x preference. Rejected for the supplied configuration.
2. Lost PC18. Supported in isolation. The real ExtMsg login path produced
   `login: PC18^DXSpider Version: ` on one line. Separating the prompt
   restored A/K. With the original input, later PC19 enabled legacy startup.
3. Downstream suppression. Inconclusive. A direct link test cannot establish
   what a distant collector received.

## Findings

- Root cause: The prompt hid PC18 from the strict frame parser.
- Existing channel tests started after login. The exact production startup bytes
  were unavailable, so the reproduction explains the symptoms without proving
  the live cause. Accepting a specific transport prefix changes compatibility.

## Decision Linkage

[ADR-0417](../decisions/ADR-0417-dxspider-login.md) limits this exception to
outbound DXSpider before local initialization. PC22 remains mandatory.

[ADR-0431](../decisions/ADR-0431-dxspider-password.md) extends that decision.
On 2026-12-18, isolated receivers at `3e9b3621` and `83bb1495` returned
`login: password: ` with no newline. Both issued PC18 after the correct
password or a blank line for an existing empty-password account with global
enforcement. Both rejected wrong or blank replies to protected accounts.
If the receiver returns `Sorry`, verify the configured password with the
operator. The same prompt occurs in both cases. These tests do not establish
the authentication settings of a live peer.

## Verification and Monitoring

Run the Go outbound login prompt cases in TestDXSpiderReferenceGoSessionStartup
and TestDXSpiderSQLiteSession. The latter supplies build 940 metadata.
After deployment and a fresh connection, check `links` for PC92? Y, then
`stat/route_node <call>` for the GoCluster Git branch on build 940.
Confirm a fresh K at the collector separately. Investigate or revert if
unrelated prefixes start negotiation or the session registers without PC22.

## References

- [Control plane](../../peer/README.md#control-plane)
- [Session tests](../../peer/pc92_interop_test.go)
