# Vector checkpoint integrity and recovery

Vector index files are derived data. The graph database remains authoritative.
A matching vector count, dimension, file size, or modification time does not prove
that a saved index belongs to the current database.

## Publication

The vector payload and its ID-to-ordinal metadata form one checkpoint. Saving
syncs the payload before publishing integrity-checked metadata. Compaction stages
a replacement payload and metadata before publishing a durable decision. Reopen
completes that decision before installing either file, so a process interruption
cannot pair compacted rows with the preceding ordinal map.

A save captures the ordinal map and the associations in one step and then syncs,
digests and publishes them. Appends and removals go on meanwhile: they never
change a row the captured map names, and the next save contains them.

Publication, compaction, and population relocation use the same checkpoint owner.
An interrupted publication leaves its recovery files in place. Operational file
errors are returned; a failed writer is not reused for subsequent mutations.

Population artifacts are admitted together by their completion certificate. If
a process stops or cancellation arrives after the vector tuple publishes but
before the remaining population files publish, the previous certificate cannot
authorize that new tuple. Restart rebuilds the population from the database; it
does not promise to retain the previous derived vector file in this case.

## Codes of the vectors

`vectors.vec.codes` holds an int8 code of each vector for searches that compare all vectors.
It is no part of the checkpoint: neither `.vec` nor `.meta` mentions it, and an earlier version
does not read it, but deletes it when it makes codes of its own. It names the checkpoint that it belongs to instead, by the digest
of the vector payload and its number of rows. A save makes the codes durable and names the
checkpoint before it and its own, so that an interruption leaves codes that belong to
whichever of the two is found. A start uses the codes of the rows in that checkpoint and cuts
off the rest. Before the first block for other rows is written, the file no longer names the
checkpoint that had those rows. Codes that name another checkpoint are ignored and made again, and a compaction,
which gives the rows other places, drops them. The log says at a start whether the codes were
taken over, and why not if there is a file that is not used; without a file it says nothing.

A build works on a copy of the vector file in a private directory. The rows of the copy have
the same places, so the codes stay valid: they are moved there with it, and back when the
build publishes its vector file, where they replace those of the file before it. A build that
is interrupted is made again from the database, and so are the codes. A rebuild through the
HTTP API begins with new files, and the codes are made for these.

The file has an identity by chance. A block has the codes of 1,024 rows and a checksum that
holds its place and this identity, so a block of another file does not pass. A block that
does not fit its checksum, or was never written, counts as not made: a search reads the rows
themselves, and the block is made again. No answer depends on the codes, only its time.

Two stores can have the file open at once, for example a serving one and one that is loaded
beside it. Both read it. The one that has only opened it does not write to it: when it wants
to, it begins a file of its own, and its codes are made for that. The one that wrote it goes on
adding blocks behind those that the other took over. A store moves or removes only a file that is still the
one it has open.

## Source validation

Admission checks both payload/association integrity and the source certificate
of the completed database population. The certificate names the vector tuple and
the full-text file it was given with, by their digests, so a file of another save
is not taken for either. It also names the text settings of the build, since the
settings file is replaced by itself. Files whose build settings are missing,
unreadable or not those of the certificate are rebuilt. If any file of a build cannot
be written, its certificate stays incomplete until a later save has written all of
them. Unsupported custom reader views cannot
implicitly inherit source authority. They rebuild through their own readers.
Time-dependent selection cannot be certified as a static population.

The producer policy is part of the certificate. Certificates from the earlier
count-based producer are rejected: that producer could certify stale live
vectors after rejecting their saved checkpoint. The first build repopulates
those derived vectors; current certified populations keep the warm-load path.
An uncertified in-process store is not current merely because it has entries.

A complete, unchanged certified population can be reopened without hydrating all
nodes. It validates the durable metadata of the database's node reader, including
embedding sidecars when vector search is enabled. Relationship indexes have their own
population and are rebuilt from the captured relationship stream. Validating the node
source still walks its metadata without decoding stored node bodies or vectors.

A running save withdraws the previous certificate before replacing changed text.
A certified native database population also retains a bounded log of node identities
changed in storage or in the search service. The next quiet save checks those
identities against one pinned durable snapshot and binds the exact saved file digests.
It does not decode any unchanged node bodies. Each database accounts for at most
2 MiB of retained storage publication facts and 1 MiB of changed index identities
for this proof. The persistent source stamp still reads the scoped metadata.

A changed schema policy, unapplied indexed change, pending write-behind overlay,
or incomplete delta prevents the ordinary save from granting a certificate. At orderly
shutdown, after the storage boundary settles, the final save can compare all the
saved node entries with a pinned view when the bounded proof is unavailable. If an
update is still missing or storage is unreadable, the next startup compares or rebuilds.

## Starting after writes

When the source or saved tuple no longer matches its certificate, restart does not
trust the files, but it uses them. It reads every stored node once, as a rebuild
does, and compares it with what the files hold for it: text, vectors, labels and
associations. A node that is held as it is stored keeps its entries. Any other is
indexed again, and entries that belong to no stored node are removed. The result
equals a rebuild whatever happened since the save: writes that were never saved,
a killed process, or a store that is older than the files. The analysis of
unchanged text and the links of the graph, which take most of a rebuild, are not
repeated. Until the comparison is done no query reads the loaded entries; if the
build fails before, none does until a later build has compared or rebuilt them.

What a rebuild derives from the stored nodes is derived the same way here. If the
vector dimensions are not fixed, the first stored vector decides them, and saved
vectors of other dimensions are discarded.

The graph file names the state of the vectors it was saved with, and both are
captured in one step. A graph saved with another state is not used. Once more
than 10 % of its vectors were inserted anew or more than 50 % removed, it is given up
at once and built anew, which is about as fast. The compressed index is trained anew
once more than one eighth of its vectors changed, which is looked at after the
comparison; its file is removed then.

An equal source certificate can restore every enabled component without a node
scan, including an authenticated BM25 checkpoint with zero documents. Disabled
components have no file to validate. A build with no text or node vectors can
record an empty population without creating a vector file that would lock in a
dimension before the first vector arrives.

A part that cannot be used, such as a damaged vector file or a keyword index in
the file format of another version, is rebuilt while the other is compared when
possible. A comparison requires compatible settings and a usable saved vector
population. A text-only build without a vector population still makes its
first checkpoint after becoming ready so that saving it delays no start.

## Storage mode and recovery

Explicit disk mode returns operational create/load failures rather than silently
switching to RAM. Auto mode reports an allowed fallback through the existing
search storage status, including its reason. Corrupt or stale derived data is
reconstructed through the population owner; unreadable storage is distinguished
from a reconstructible checkpoint mismatch.

This protocol changes derived search files, not authoritative entity payloads or
existing Badger keys. Old derived files without the required integrity/source
proof are rebuilt from the database.

## Validation boundaries

Process-crash tests cover reordered and empty compactions before publication,
after each protocol boundary, and after completion. They assert exact vectors
and IDs, absence of deleted entries, and successful subsequent mutation/save.
These tests exercise abrupt process exit; they do not emulate hardware power
loss. Durability additionally relies on the filesystem's documented sync and
atomic-rename guarantees.
