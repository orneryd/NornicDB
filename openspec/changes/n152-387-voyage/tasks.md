# N152-387

- [x] Reproduce on release/v1.5.6 at 457c2a0ce. A one-second stub timeout expired while the race detector processed the 1,000-document request. The fixture now uses the normal bounded client timeout.
- [x] Run TestRerankerUndocumentedModelKeepsAPIRequestCap five times under the race detector.
- [ ] Confirm package and review results before integration.
