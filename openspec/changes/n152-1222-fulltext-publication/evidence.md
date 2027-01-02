# N152-1222 verification notes

The release baseline is `93b9a7461462db70c13ec3daecfb0b089af44c85`. The public regression showed 40 indexed bodies reread during delivery and 40 more after the next delivered update, with no change in ranked rows. With two matching documents published together the release reread 42 bodies in each query.

The change preserves the existing event-journal route. When its certificate is unavailable, a retained synchronous projection can look up changed identities in a pinned physical snapshot. Each namespace and entity kind shares one bounded identity log. A projection lease holds only its own cut and a reference to the log between requests. Coverage loss is explicit and does not create an unbounded wait on notifications.

An independent Codex reviewer traced the publication boundary, authorization and buffered fallbacks. Their review found duplicate per-index storage and iteration over dead subscriptions in the first implementation. The revised owner stores each ID once per namespace and entity kind, and retains each projection's earlier cut until consumed or invalidated by the bounded history policy. The independent review found no remaining source blocker on `0e30444c6`.

PRs #2530 and #2532 cover result field projection and retained search population. They do not change the full-text publication certificate. The existing native affected-fact owner already serves node presence, so snapshot repair uses that owner instead of adding another discovery path.

The final runtime revision `d601a5ff2` preserves the existing concrete namespaced snapshot reader and rejects invalid storage cuts. The storage, search, and Cypher packages passed at that revision, along with focused storage and Cypher race checks. The latest combined product files match the integration probe `351250bc8`, where focused storage and Cypher and the nil-context census passed.

The regenerated census on release `f8e3e4021` adds 14 field-write records for the shared full-text history. Exact readers and writers are named in the census. Current-artifact and write-order checks pass without regeneration mode.
