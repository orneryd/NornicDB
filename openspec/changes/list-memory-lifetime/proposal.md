# List evaluation ownership

Correct range and list-loop accounting at the existing expression, loop, and row owners. Keep temporary sibling lists charged until expression handoff, release discarded iteration values, and account retained loop results including the final reduce step. Preserve the cheap 64 MiB admission path. Above it, adopt the user-approved runtime live-heap headroom ceiling, capped at half the configured runtime limit; an absent runtime limit retains the 64 MiB fallback. Quoted function names use the callable-name reader.

Borrowed inputs reuse the canonical parameter owner, including converted row carriers and contained string/slice aliases. Size-cache identities are weak so discarded values can be collected. New nested payloads, list backing capacity, and copy overlap remain counted.
