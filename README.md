# Bazaar Compute Lark / Feishu Channel Plugin

Official Lark / Feishu channel plugin for Bazaar Compute 0.4

### Live acceptance coverage

The live test uses the common `pkg/channeltest` suite from
[open-bazaar/test-bazaar-plugin](https://github.com/open-bazaar/test-bazaar-plugin).
`tests/acceptance.json` declares automated scenarios and explains unavailable
levels; `tests/*_live_e2e_test.go` supplies the real platform driver. A skipped
scenario is not a passing result. PR and release CI reuse the same live test.

CI runs one Linux offline job and one Linux live job. The transport driver uses
Linux's `ss` command for socket interruption; this plugin has no separate native
installation or OS-specific implementation that warrants extra offline OS jobs.
