package worldstore

import (
	"sort"

	bolt "go.etcd.io/bbolt"
)

type worldDataOrderMeta struct {
	version uint64
	epoch   uint64
	writer  string
}

// verifyWorldData reconstructs and validates the independent world-data
// journal buckets on restart. A legacy database with none of these buckets is
// valid and is upgraded after verification; a database with only some of them
// is corrupt.
func verifyWorldData(tx *bolt.Tx, instance [16]byte) error {
	present := 0
	for _, name := range worldDataBuckets {
		if tx.Bucket([]byte(name)) != nil {
			present++
		}
	}
	if present == 0 {
		return nil
	}
	if present != len(worldDataBuckets) {
		return corruptf("world-data buckets are incomplete")
	}
	entries := tx.Bucket([]byte(bucketWorldDataEntries))
	heads := tx.Bucket([]byte(bucketWorldDataHeads))
	operations := tx.Bucket([]byte(bucketWorldDataOperations))
	worlds := tx.Bucket([]byte(bucketWorldDataWorlds))

	lastSequence := make(map[string]uint64)
	seenOperations := make(map[string]struct{})
	worldVersions := make(map[string]map[uint64]worldDataOrderMeta)
	entryCount := 0
	err := entries.ForEach(func(key, raw []byte) error {
		if raw == nil {
			return corruptf("world-data entry bucket contains a nested bucket")
		}
		world, name, sequence, err := decodeWorldDataEntryKey(key)
		if err != nil {
			return err
		}
		entry, err := decodeWorldDataEntry(instance, world, name, sequence, raw)
		if err != nil {
			return err
		}
		write := entry.Write
		operationKey := encodeWorldDataOperationKey(world, write.Writer, write.OperationID)
		if _, duplicate := seenOperations[string(operationKey)]; duplicate {
			return corruptf("world-data operation index is referenced by two entries")
		}
		seenOperations[string(operationKey)] = struct{}{}
		indexedName, indexedSequence, err := decodeWorldDataOperation(instance, operationKey, operations.Get(operationKey))
		if err != nil || indexedName != name || indexedSequence != sequence {
			return corruptf("world-data operation index disagrees with entry %s/%s sequence %d", world, name, sequence)
		}
		nameKey := string(encodeWorldDataKey(world, name))
		previous := lastSequence[nameKey]
		if sequence != previous+1 || write.PreviousSequence != previous {
			return corruptf("world-data entry %s/%s sequence %d conflicts with committed history", world, name, sequence)
		}
		lastSequence[nameKey] = sequence
		versions := worldVersions[world]
		if versions == nil {
			versions = make(map[uint64]worldDataOrderMeta)
			worldVersions[world] = versions
		}
		if _, duplicate := versions[entry.Receipt.Version]; duplicate {
			return corruptf("world-data version %d is duplicated in world %s", entry.Receipt.Version, world)
		}
		versions[entry.Receipt.Version] = worldDataOrderMeta{version: entry.Receipt.Version,
			epoch: write.Epoch, writer: write.Writer}
		entryCount++
		return nil
	})
	if err != nil {
		return err
	}

	headCount := 0
	err = heads.ForEach(func(key, raw []byte) error {
		if raw == nil {
			return corruptf("world-data head bucket contains a nested bucket")
		}
		world, name, err := decodeWorldDataKey(key)
		if err != nil {
			return err
		}
		sequence, err := decodeIndex(raw, instance, worldDataHeadDomain, key)
		if err != nil {
			return err
		}
		last, exists := lastSequence[string(encodeWorldDataKey(world, name))]
		if !exists || last != sequence {
			return corruptf("world-data head index disagrees with committed history for %s/%s", world, name)
		}
		headCount++
		return nil
	})
	if err != nil {
		return err
	}
	if headCount != len(lastSequence) {
		return corruptf("world-data journal has orphaned head records")
	}

	worldCount := 0
	err = worlds.ForEach(func(key, raw []byte) error {
		if raw == nil {
			return corruptf("world-data world bucket contains a nested bucket")
		}
		world, err := decodeWorldDataWorldKey(key)
		if err != nil {
			return err
		}
		index, err := decodeWorldDataWorld(instance, key, raw)
		if err != nil {
			return err
		}
		versions := worldVersions[world]
		if len(versions) == 0 {
			return corruptf("world-data world index exists without entries for %s", world)
		}
		ordered := make([]worldDataOrderMeta, 0, len(versions))
		for _, meta := range versions {
			ordered = append(ordered, meta)
		}
		sort.Slice(ordered, func(i, j int) bool { return ordered[i].version < ordered[j].version })
		for position, meta := range ordered {
			if meta.version != uint64(position+1) {
				return corruptf("world-data versions are not contiguous in world %s", world)
			}
			if position > 0 {
				previous := ordered[position-1]
				if meta.epoch < previous.epoch || meta.epoch == previous.epoch && meta.writer != previous.writer {
					return corruptf("world-data entry version %d conflicts with world %s fencing history", meta.version, world)
				}
			}
		}
		latest := ordered[len(ordered)-1]
		if index.Version != latest.version || index.Epoch != latest.epoch || index.Writer != latest.writer {
			return corruptf("world-data world index disagrees with committed history for %s", world)
		}
		worldCount++
		return nil
	})
	if err != nil {
		return err
	}
	if worldCount != len(worldVersions) {
		return corruptf("world-data journal has orphaned world index records")
	}
	for _, index := range []struct {
		name     string
		bucket   *bolt.Bucket
		expected int
	}{
		{bucketWorldDataEntries, entries, entryCount},
		{bucketWorldDataHeads, heads, len(lastSequence)},
		{bucketWorldDataOperations, operations, entryCount},
		{bucketWorldDataWorlds, worlds, len(worldVersions)},
	} {
		actual, err := countBucketRecords(index.bucket)
		if err != nil {
			return err
		}
		if actual != index.expected {
			return corruptf("world-data journal has orphaned %s records", index.name)
		}
	}
	return nil
}
