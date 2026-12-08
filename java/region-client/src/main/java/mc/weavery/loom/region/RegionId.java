package mc.weavery.loom.region;

import mc.weavery.loom.region.v1.Region;

import java.util.Set;

public record RegionId(String world, int x, int z) {
    public RegionId {
        if (world == null || !world.matches("[A-Za-z0-9_.:-]+")) {
            throw new IllegalArgumentException("world contains unsupported characters");
        }
    }

    public Region toProto() {
        return Region.newBuilder().setWorld(world).setX(x).setZ(z).build();
    }

    /** All regions whose chunks can be mutated by a center-region tick. */
    public Set<RegionId> lockFootprint() {
        RegionId[] footprint = new RegionId[9];
        int index = 0;
        for (int xOffset = -1; xOffset <= 1; xOffset++) {
            for (int zOffset = -1; zOffset <= 1; zOffset++) {
                footprint[index++] = new RegionId(world, Math.addExact(x, xOffset), Math.addExact(z, zOffset));
            }
        }
        return Set.of(footprint);
    }

    @Override
    public String toString() {
        return world + ":" + x + ":" + z;
    }
}
