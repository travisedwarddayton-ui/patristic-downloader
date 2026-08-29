# The PDF corpus lives on the cold tier, not here

**Archived:** 2026-07-29. **Reclaimed:** 257 GB.

This directory is intentionally empty. The corpus was moved to the USB cold tier
because `/mnt/projects` hit its 90% alert threshold and this tree was the single
largest consumer on the volume.

## Where it is

```
/mnt/coldtier/archive/patristic-downloader/data/pdfs/
```

`/dev/sda1`, LABEL=`PROJECTS`, 916 GB. **Mounted on demand, NOT in fstab.** Mount it
before you expect the files to be there:

```bash
sudo mount /dev/sda1 /mnt/coldtier
```

## What is there

21,665 files, 253 GB. 21,540 gzipped unprocessed PDFs plus 125 PDFs.

## Why this was safe

The ingest was frozen by decision on 2026-07-10. Every file in the tree carried a
last-write of that date, with zero writes and zero open handles in the 19 days since.

Before deleting, the mirror was verified three ways:

1. **Exhaustive size+path diff** across all files: 41 differing lines, every one of
   them a source-only `*.part` orphan. **Zero** real files differed.
2. **Content checksums** on a 9-file sample spread across the tree: all `md5sum`
   identical between source and cold tier.
3. **No holders**: PIDs reported by `fuser -m` were whole-filesystem users; neither
   had any open fd or mmap inside this tree (`0/0` in `/proc/<pid>/{fd,maps}`).

41 orphaned `*.part` partial downloads (4.51 GB) were deleted outright rather than
archived. They were never on the cold tier and were not valid files.

## Gotcha if you rsync or du the cold tier

There is a symlink at the cold tier root:

```
/mnt/coldtier/projects -> /mnt/projects
```

Any recursive `rsync`/`du` there **must** use `--no-links` (or an equivalent exclude)
or it will recurse back into the live drive and fill the USB.

## Do not push this to Proton Drive

The account is API-locked (`Code=2028, Status=422`) so all Drive API access fails, and
the corpus contains the copyrighted Philokalia — a local encrypted drive beats any
cloud target for it. See the disk-reclaim memory for the full reasoning.
