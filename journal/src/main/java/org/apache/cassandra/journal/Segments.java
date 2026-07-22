package org.apache.cassandra.journal;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

import accord.utils.Invariants;

class Segments<K, V>
{
    private final Map<Long, Segment<K, V>> segments;
    private List<Segment<K, V>> sorted;

    Segments(Map<Long, Segment<K, V>> segments) { this.segments = segments; }
    static <K, V> Segments<K, V> of(Collection<Segment<K, V>> segments) { Map<Long, Segment<K, V>> m = newMap(segments.size()); for (Segment<K, V> s : segments) m.put(s.descriptor.timestamp, s); return new Segments<>(m); }
    static <K, V> Segments<K, V> none() { return new Segments<>(emptyMap()); }
    Segments<K, V> withNewActiveSegment(ActiveSegment<K, V> activeSegment) { Map<Long, Segment<K, V>> m = new HashMap<>(segments); Invariants.require(m.put(activeSegment.descriptor.timestamp, activeSegment) == null); return new Segments<>(m); }
    Segments<K, V> withoutEmptySegment(ActiveSegment<K, V> activeSegment) { Map<Long, Segment<K, V>> m = new HashMap<>(segments); Segment<K, V> old = m.remove(activeSegment.descriptor.timestamp); Invariants.require(old != null && old.asActive().isEmpty()); return new Segments<>(m); }
    Segments<K, V> withCompletedSegment(ActiveSegment<K, V> activeSegment, StaticSegment<K, V> staticSegment) { Map<Long, Segment<K, V>> m = new HashMap<>(segments); Segment<K, V> old = m.put(staticSegment.descriptor.timestamp, staticSegment); Invariants.require(old == activeSegment); return new Segments<>(m); }
    Segments<K, V> withCompactedSegments(Collection<StaticSegment<K, V>> oldSegments, Collection<StaticSegment<K, V>> compactedSegments) { Map<Long, Segment<K, V>> m = new HashMap<>(segments); for (StaticSegment<K, V> old : oldSegments) m.remove(old.descriptor.timestamp); for (StaticSegment<K, V> s : compactedSegments) m.put(s.descriptor.timestamp, s); return new Segments<>(m); }
    Iterable<Segment<K, V>> all() { return segments.values(); }
    List<Segment<K, V>> allSorted(boolean asc) { if (sorted == null) { sorted = new ArrayList<>(segments.values()); Collections.sort(sorted); } if (asc) return sorted; List<Segment<K, V>> reversed = new ArrayList<>(sorted); Collections.reverse(reversed); return reversed; }
    boolean isSwitched(ActiveSegment<K, V> active) { Segment<K, V> s = segments.get(active.descriptor.timestamp); return s != null && s.isStatic(); }
    void selectStatic(Collection<StaticSegment<K, V>> into) { for (Segment<K, V> s : segments.values()) if (s.isStatic()) into.add(s.asStatic()); }
    Segments<K, V> select(Predicate<Segment<K, V>> test) { Map<Long, Segment<K, V>> m = null; for (Segment<K, V> s : segments.values()) if (test.test(s)) { if (m == null) m = newMap(8); m.put(s.descriptor.timestamp, s);} return new Segments<>(m == null ? emptyMap() : m); }
    static class ReferencedSegments<K, V> extends Segments<K, V> implements AutoCloseable { ReferencedSegments(Map<Long, Segment<K, V>> segments) { super(segments); } public int count() { int i = 0; for (Segment<K, V> ignored : all()) i++; return i; } @Override public void close() {} }
    ReferencedSegments<K, V> selectAndReference(Predicate<Segment<K, V>> test) { return new ReferencedSegments<>(select(test).segments); }
    @SuppressWarnings("unchecked") private static <K, V> Map<K, V> emptyMap() { return (Map<K, V>) Collections.emptyMap(); }
    private static <K, V> Map<K, V> newMap(int expectedSize) { return new HashMap<>(Math.max(16, expectedSize)); }
}
