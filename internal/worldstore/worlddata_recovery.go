package worldstore

import (
	"bytes"
	"sort"

	bolt "go.etcd.io/bbolt"
)

type worldDataOrderMeta struct {
	version uint64
	epoch   uint64
	writer  string
}

// verifyWorldData reconstructs and validates the independent world-data
// journal and its durable metadata markers. A legacy database with none of
// the world-data buckets and no metadata marker is valid and is upgraded after
// verification. Once the feature marker exists, missing buckets, missing
// manifests, or changed counts fail closed instead of silently creating an
// empty metadata journal.
func verifyWorldData(tx *bolt.Tx, instance [16]byte, schema string) error {
	meta := tx.Bucket([]byte(bucketMeta))
	if meta == nil {
		return corruptf("meta bucket is missing")
	}
	featureRaw := meta.Get([]byte(metaWorldDataFeatureKey))
	manifests, err := loadWorldDataManifests(meta, instance)
	if err != nil {
		return err
	}
	present := 0
	for _, name := range worldDataBuckets {
		if tx.Bucket([]byte(name)) != nil {
			present++
		}
	}
	if featureRaw == nil {
		if schema == schemaMagicV2 {
			return corruptf("schema v2 requires the world-data feature marker")
		}
		if len(manifests) != 0 {
			return corruptf("world-data manifests exist without the feature marker")
		}
		if present == 0 {
			return nil
		}
		if present != len(worldDataBuckets) {
			return corruptf("world-data buckets are incomplete")
		}
		return verifyWorldDataStructure(tx, instance, nil)
	}
	feature, err := decodeWorldDataFeature(instance, featureRaw)
	if err != nil {
		return err
	}
	if present != len(worldDataBuckets) {
		return corruptf("world-data buckets are incomplete")
	}
	return verifyWorldDataStructure(tx, instance, &feature)
}

func loadWorldDataManifests(meta *bolt.Bucket, instance [16]byte) (map[string]worldDataManifest, error) {
	manifests := make(map[string]worldDataManifest)
	if meta == nil {
		return manifests, nil
	}
	prefix := []byte(metaWorldDataManifestPrefix)
	cursor := meta.Cursor()
	for key, raw := cursor.Seek(prefix); key != nil && bytes.HasPrefix(key, prefix); key, raw = cursor.Next() {
		if raw == nil {
			return nil, corruptf("world-data manifest bucket contains a nested bucket")
		}
		world, err := decodeWorldDataManifestKey(key)
		if err != nil {
			return nil, err
		}
		manifest, err := decodeWorldDataManifest(instance, key, raw)
		if err != nil {
			return nil, err
		}
		if _, duplicate := manifests[world]; duplicate {
			return nil, corruptf("duplicate world-data manifest for %s", world)
		}
		manifests[world] = manifest
	}
	return manifests, nil
}

func verifyWorldDataStructure(tx *bolt.Tx, instance [16]byte, feature *worldDataFeature) error {
	entries := tx.Bucket([]byte(bucketWorldDataEntries))
	heads := tx.Bucket([]byte(bucketWorldDataHeads))
	operations := tx.Bucket([]byte(bucketWorldDataOperations))
	worlds := tx.Bucket([]byte(bucketWorldDataWorlds))
	if entries == nil || heads == nil || operations == nil || worlds == nil {
		return corruptf("world-data buckets are missing")
	}

	lastSequence := make(map[string]uint64)
	seenOperations := make(map[string]struct{})
	worldVersions := make(map[string]map[uint64]worldDataOrderMeta)
	worldEntryCounts := make(map[string]uint64)
	worldNames := make(map[string]map[string]struct{})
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
		previous, seen := lastSequence[nameKey]
		if feature == nil {
			// A pre-marker journal has no retention and no suffix: every name must
			// start at sequence 1 with no predecessor.
			if !seen {
				if sequence != 1 || write.PreviousSequence != 0 {
					return corruptf("pre-marker world-data entry %s/%s starts at sequence %d (previous %d)", world, name, sequence, write.PreviousSequence)
				}
			} else if sequence != previous+1 || write.PreviousSequence != previous {
				return corruptf("pre-marker world-data entry %s/%s sequence %d conflicts with committed history", world, name, sequence)
			}
		} else if seen && (sequence != previous+1 || write.PreviousSequence != previous) {
			return corruptf("world-data entry %s/%s sequence %d conflicts with committed history", world, name, sequence)
		}
		// Only a retained journal with the feature marker may have a suffix whose
		// first entry has a pruned predecessor; decode verifies previous < sequence.
		lastSequence[nameKey] = sequence
		versions := worldVersions[world]
		if versions == nil {
			versions = make(map[uint64]worldDataOrderMeta)
			worldVersions[world] = versions
			worldNames[world] = make(map[string]struct{})
		}
		if _, duplicate := versions[entry.Receipt.Version]; duplicate {
			return corruptf("world-data version %d is duplicated in world %s", entry.Receipt.Version, world)
		}
		versions[entry.Receipt.Version] = worldDataOrderMeta{version: entry.Receipt.Version,
			epoch: write.Epoch, writer: write.Writer}
		worldNames[world][name] = struct{}{}
		worldEntryCounts[world]++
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
		for position := 1; position < len(ordered); position++ {
			previous := ordered[position-1]
			meta := ordered[position]
			if meta.epoch < previous.epoch || meta.epoch == previous.epoch && meta.writer != previous.writer {
				return corruptf("world-data entry version %d conflicts with world %s fencing history", meta.version, world)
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
	manifests, err := loadWorldDataManifests(tx.Bucket([]byte(bucketMeta)), instance)
	if err != nil {
		return err
	}
	if feature == nil {
		if len(manifests) != 0 {
			return corruptf("world-data manifests exist without the feature marker")
		}
		for world, versions := range worldVersions {
			var maxVersion uint64
			for version := range versions {
				if version > maxVersion {
					maxVersion = version
				}
			}
			if maxVersion == 0 || uint64(len(versions)) != maxVersion {
				return corruptf("pre-marker world-data versions are not contiguous from 1 in world %s", world)
			}
		}
		return nil
	}
	if feature.EntryCount != uint64(entryCount) || feature.WorldCount != uint64(len(worldVersions)) {
		return corruptf("world-data feature marker counts disagree with committed entries")
	}
	if len(manifests) != len(worldVersions) {
		return corruptf("world-data manifests disagree with committed worlds")
	}
	for world, versions := range worldVersions {
		manifest, exists := manifests[world]
		if !exists {
			return corruptf("world-data manifest is missing for %s", world)
		}
		var maxVersion uint64
		for version := range versions {
			if version > maxVersion {
				maxVersion = version
			}
		}
		expected := worldDataManifest{
			Version: maxVersion, EntryCount: worldEntryCounts[world],
			NameCount: uint64(len(worldNames[world])),
		}
		if manifest != expected {
			return corruptf("world-data manifest disagrees with committed history for %s", world)
		}
	}
	return nil
}

// ensureWorldDataMetadata installs the feature marker and per-world manifest
// for a fresh or legacy journal. Existing world-data entries from the
// pre-marker format are counted and preserved; a corrupt or partial marker set
// fails closed.
func ensureWorldDataMetadata(db *bolt.DB, instance [16]byte) error {
	return db.Update(func(tx *bolt.Tx) error {
		meta := tx.Bucket([]byte(bucketMeta))
		if meta == nil {
			return corruptf("meta bucket is missing")
		}
		if meta.Get([]byte(metaWorldDataFeatureKey)) != nil {
			return nil
		}
		manifests, err := loadWorldDataManifests(meta, instance)
		if err != nil {
			return err
		}
		if len(manifests) != 0 {
			return corruptf("world-data manifests exist without the feature marker")
		}
		computed, entryCount, err := scanWorldDataManifests(tx, instance)
		if err != nil {
			return err
		}
		feature := worldDataFeature{
			Format: worldDataFeatureFormat, EntryCount: uint64(entryCount),
			WorldCount: uint64(len(computed)),
		}
		for world, manifest := range computed {
			key := worldDataManifestKey(world)
			if err := meta.Put(key, encodeWorldDataManifest(instance, key, manifest)); err != nil {
				return err
			}
		}
		return meta.Put([]byte(metaWorldDataFeatureKey), encodeWorldDataFeature(instance, feature))
	})
}

func scanWorldDataManifests(tx *bolt.Tx, instance [16]byte) (map[string]worldDataManifest, int, error) {
	entries := tx.Bucket([]byte(bucketWorldDataEntries))
	if entries == nil {
		return nil, 0, corruptf("world-data entries bucket is missing")
	}
	counts := make(map[string]uint64)
	names := make(map[string]map[string]struct{})
	maxVersions := make(map[string]uint64)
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
		counts[world]++
		if names[world] == nil {
			names[world] = make(map[string]struct{})
		}
		names[world][name] = struct{}{}
		if entry.Receipt.Version > maxVersions[world] {
			maxVersions[world] = entry.Receipt.Version
		}
		entryCount++
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	manifests := make(map[string]worldDataManifest, len(counts))
	for world, count := range counts {
		manifests[world] = worldDataManifest{
			Version: maxVersions[world], EntryCount: count,
			NameCount: uint64(len(names[world])),
		}
	}
	return manifests, entryCount, nil
}
