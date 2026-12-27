package com.landawn.abacus.da;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.util.AbstractSet;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.ConcurrentModificationException;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.Queue;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.DelayQueue;
import java.util.concurrent.Delayed;
import java.util.concurrent.PriorityBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import com.google.common.collect.ImmutableList;
import com.landawn.abacus.annotation.AccessFieldByMethod;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.parser.ParserUtil.PropInfo;
import com.landawn.abacus.util.ImmutableSet;

class DottedPathsTest {

    // ---- hasColumnOverrides / property ------------------------------------------------------------------------------

    @Test
    void exactColumnsSurviveCaseFoldingInBeanAndSetPaths() {
        final var info = ParserUtil.getBeanInfo(CaseColumns.class);
        assertTrue(DottedPaths.hasColumnOverrides(CaseColumns.class));
        assertEquals("upper", DottedPaths.property(info, "UPC").name);
        assertEquals("lower", DottedPaths.property(info, "upc").name);
        assertSame(info.getPropInfo("Upc"), DottedPaths.property(info, "Upc"));
        assertNull(DottedPaths.property(info, "other"));
        assertFalse(DottedPaths.hasColumnOverrides(Swapped.class));
        assertEquals("left", DottedPaths.property(ParserUtil.getBeanInfo(Swapped.class), "left").name);

        final var root = new AliasedPaths();
        final var paths = ParserUtil.getBeanInfo(AliasedPaths.class);
        assertTrue(DottedPaths.set(root, DottedPaths.resolve(paths, "ROWS.UPC"), "a", null));
        assertTrue(DottedPaths.set(root, DottedPaths.resolve(paths, "rows.upc"), 7L, null));
        assertEquals("a", root.primary.getFirst().upper);
        assertNull(root.primary.getFirst().lower);
        assertNull(root.secondary.getFirst().upper);
        assertEquals(7L, root.secondary.getFirst().lower);
    }

    @Test
    void exactNamesWinOverColumnsAndExactColumnsWinOverCaseVariants() {
        final var info = ParserUtil.getBeanInfo(Mixed.class);
        assertFalse(DottedPaths.hasColumnOverrides(Mixed.class));
        assertSame(info.getPropInfo("upc"), DottedPaths.property(info, "upc"));
        assertEquals("code", DottedPaths.property(info, "UPC").name);
        // A Java property name takes precedence over an equal column name of another property.
        assertEquals("a", DottedPaths.property(info, "a").name);
        assertEquals("b", DottedPaths.property(info, "b").name);
    }

    @Test
    void exactColumnOverridesWorkWhenShadowedByUnannotatedField() {
        final var info = ParserUtil.getBeanInfo(MixedCaseShadow.class);
        assertEquals("upper", DottedPaths.property(info, "UPC").name);
        assertEquals("upc", DottedPaths.property(info, "upc").name);

        final var reverseInfo = ParserUtil.getBeanInfo(MixedCaseShadowReverse.class);
        assertEquals("upper", DottedPaths.property(reverseInfo, "UPC").name);
        assertEquals("upc", DottedPaths.property(reverseInfo, "upc").name);

        final var rootInfo = ParserUtil.getBeanInfo(MixedCaseRoot.class);
        final var resolved = DottedPaths.resolve(rootInfo, "item.UPC");
        assertEquals(2, resolved.size());
        assertEquals("upper", resolved.getLast().name);
        assertEquals(Long.class, resolved.getLast().clazz);

        final var resolvedReverse = DottedPaths.resolve(rootInfo, "reverseItem.UPC");
        assertEquals(2, resolvedReverse.size());
        assertEquals("upper", resolvedReverse.getLast().name);
        assertEquals(Long.class, resolvedReverse.getLast().clazz);

        final var multiInfo = ParserUtil.getBeanInfo(MultipleOverrides.class);
        assertTrue(DottedPaths.hasColumnOverrides(MultipleOverrides.class));
        assertEquals("upperUpc", DottedPaths.property(multiInfo, "UPC").name);
        assertEquals("lowerUpc", DottedPaths.property(multiInfo, "upc").name);
        assertEquals("upperSku", DottedPaths.property(multiInfo, "SKU").name);
        assertEquals("lowerSku", DottedPaths.property(multiInfo, "sku").name);

        final var multiRoot = ParserUtil.getBeanInfo(MultipleOverridesRoot.class);
        final var plainPath = DottedPaths.resolve(multiRoot, "item.plain");
        assertEquals(2, plainPath.size());
        assertEquals("plain", plainPath.getLast().name);
    }

    // ---- resolve ----------------------------------------------------------------------------------------------------

    @Test
    void unresolvedPathsDoNotGuessAnElementOrDropEmptySegments() {
        final var info = ParserUtil.getBeanInfo(Forest.class);
        for (final String key : List.of("unknown", "unknown.text", "groups.unknown", "groups..text", "groups.branches.nodes.",
                "groups.branches.nodes.text.value")) {
            assertTrue(DottedPaths.resolve(info, key).isEmpty(), key);
        }
    }

    @Test
    void cachedPathsDistinguishNamesWithTheSameHashAndSkipVeryLongNames() {
        final var info = ParserUtil.getBeanInfo(Collisions.class);
        assertEquals("Aa.text".hashCode(), "BB.text".hashCode());
        for (int i = 0; i < 3; i++) {
            assertEquals(CheckedNode.class, DottedPaths.resolve(info, "Aa.text").getLast().declaringClass);
            assertEquals(Node.class, DottedPaths.resolve(info, "BB.text").getLast().declaringClass);
            assertTrue(DottedPaths.resolve(info, "Aa.missing").isEmpty());
            assertTrue(DottedPaths.resolve(info, "Aa.missing").isEmpty());
        }

        final var longPath = DottedPaths.resolve(ParserUtil.getBeanInfo(Node.class), "child.".repeat(64) + "text");
        assertEquals(65, longPath.size());
        assertEquals("text", longPath.getLast().name);
    }

    @Test
    void parameterizedOwnersResolveDifferentTypesForTheSamePath() throws ReflectiveOperationException {
        final var numbers = ParserUtil.getBeanInfo(Types.class.getDeclaredField("numbers").getGenericType());
        final var words = ParserUtil.getBeanInfo(Types.class.getDeclaredField("words").getGenericType());
        for (int i = 0; i < 3; i++) {
            assertEquals(Long.class, DottedPaths.resolve(numbers, "entries.value").getLast().clazz);
            assertEquals(String.class, DottedPaths.resolve(words, "entries.value").getLast().clazz);
        }
    }

    @Test
    void resolveRecoversOpenBoundedTypeVariablesOnIntermediateBeans() {
        final var rootInfo = ParserUtil.getBeanInfo(BoundedBoxRoot.class);
        final var direct = DottedPaths.resolve(rootInfo, "box.id");
        assertEquals(2, direct.size());
        assertEquals(Long.class, direct.getLast().clazz);

        final var throughList = DottedPaths.resolve(rootInfo, "boxes.id");
        assertEquals(2, throughList.size());
        assertEquals(Long.class, throughList.getLast().clazz);

        final var rawChildInfo = ParserUtil.getBeanInfo(RawBoundedChild.class);
        final var rawChildPath = DottedPaths.resolve(rawChildInfo, "child.text");
        assertEquals(2, rawChildPath.size());
        assertEquals("text", rawChildPath.getLast().name);

        final var holderInfo = ParserUtil.getBeanInfo(RawBoundedParentHolder.class);
        final var nestedRawPath = DottedPaths.resolve(holderInfo, "rawChild.id");
        assertEquals(2, nestedRawPath.size());
        assertEquals(Long.class, nestedRawPath.getLast().clazz);
    }

    @Test
    void resolveRecomputesCachedPathWhenBeanInfoIsRefreshed() {
        final var before = ParserUtil.getBeanInfo(RefreshableBean.class);
        assertEquals("text", DottedPaths.resolve(before, "child.text").getLast().name);
        ParserUtil.refreshBeanPropInfo(RefreshableBean.class);
        final var after = ParserUtil.getBeanInfo(RefreshableBean.class);
        assertEquals("text", DottedPaths.resolve(after, "child.text").getLast().name);
    }

    // ---- isWritable -------------------------------------------------------------------------------------------------

    @Test
    void immutableRootRequiresAConstructorSlotForAnIntermediate() {
        final var info = ParserUtil.getBeanInfo(View.class);
        assertFalse(DottedPaths.isWritable(info, List.of()));
        assertFalse(DottedPaths.isWritable(info, info.getPropInfoChain("computed.text")));
        assertTrue(DottedPaths.isWritable(info, info.getPropInfoChain("writable.text")));
    }

    // ---- setDirect --------------------------------------------------------------------------------------------------

    @Test
    void directAssignmentsOnlyNeedStorageForPotentialBuilderIntermediates() {
        final var mutable = ParserUtil.getBeanInfo(Node.class);
        final Node parent = new Node();
        final Node child = new Node();
        assertNull(DottedPaths.setDirect(mutable, parent, mutable.getPropInfo("child"), child, null));
        assertSame(child, parent.getChild());

        final var record = ParserUtil.getBeanInfo(View.class);
        final Object arguments = record.createBeanResult();
        assertNull(DottedPaths.setDirect(record, arguments, record.getPropInfo("writable"), child, null));
        assertSame(child, ((View) record.finishBeanResult(arguments)).writable());

        final var built = ParserUtil.getBeanInfo(BuiltNodes.class);
        final Object builder = built.createBeanResult();
        assertNull(DottedPaths.setDirect(built, builder, built.getPropInfo("name"), "flat", null));
        assertNull(DottedPaths.setDirect(built, builder, built.getPropInfo("rows"), null, null));
        final var state = DottedPaths.setDirect(built, builder, built.getPropInfo("rows"), List.of(child), null);
        assertTrue(state.containsKey(built.getPropInfo("rows")));
        assertSame(state, DottedPaths.setDirect(built, builder, built.getPropInfo("rows"), null, state));
        assertFalse(state.containsKey(built.getPropInfo("rows")));
        assertEquals("flat", ((BuiltNodes) built.finishBeanResult(builder)).getName());
    }

    @Test
    void builderDirectAssignmentHandlesCustomSetterParametersErasedGenericsAndFieldAccess() throws ReflectiveOperationException {
        final var info = ParserUtil.getBeanInfo(FlexibleBuilt.class);
        final Object builder = info.createBeanResult();
        Map<PropInfo, Object> state = null;
        state = DottedPaths.setDirect(info, builder, info.getPropInfo("coded"), 7, state);
        state = DottedPaths.setDirect(info, builder, info.getPropInfo("named"), "alpha", state);
        state = DottedPaths.setDirect(info, builder, info.getPropInfo("any"), "raw", state);
        state = DottedPaths.setDirect(info, builder, info.getPropInfo("typed"), Map.of("text", "converted"), state);
        state = DottedPaths.setDirect(info, builder, info.getPropInfo("fieldNode"), Map.of("text", "viaField"), state);
        final var built = (FlexibleBuilt) info.finishBeanResult(builder);
        assertEquals("7", built.getCoded().getText());
        assertEquals("alpha", built.getNamed().getText());
        assertEquals("raw", built.getAny().getText());
        assertEquals("converted", built.getTyped().getText());
        assertEquals("viaField", ((Node) state.get(info.getPropInfo("fieldNode"))).getText());

        final var genericInfo = ParserUtil.getBeanInfo(GenericBuiltHolder.class.getDeclaredField("generic").getGenericType());
        final Object genericBuilder = genericInfo.createBeanResult();
        final var genericState = DottedPaths.setDirect(genericInfo, genericBuilder, genericInfo.getPropInfo("item"), Map.of("text", "erased"), null);
        assertTrue(DottedPaths.set(genericBuilder, DottedPaths.resolve(genericInfo, "item.text"), "updated", genericState));
        final var genericBuilt = (GenericBuilt<?>) genericInfo.finishBeanResult(genericBuilder);
        assertEquals("updated", ((Node) genericBuilt.getItem()).getText());
    }

    @Test
    void builderCachesTheActualReplacementOfAnUnmodifiableLeadingNull() {
        final var info = ParserUtil.getBeanInfo(BuiltNodes.class);
        final Object builder = info.createBeanResult();
        final Node other = new Node();
        final List<Node> original = Collections.unmodifiableList(java.util.Arrays.asList(null, other));
        final var rows = info.getPropInfo("rows");
        final Map<PropInfo, Object> state = DottedPaths.setDirect(info, builder, rows, original, null);
        final var first = DottedPaths.resolve(info, "rows.text");
        assertThrows(IllegalStateException.class, () -> DottedPaths.setLazy(builder, first, () -> {
            throw new IllegalStateException("conversion");
        }, state));
        assertSame(original, state.get(rows));
        assertTrue(DottedPaths.set(builder, first, "parent", state));
        assertTrue(DottedPaths.set(builder, DottedPaths.resolve(info, "rows.child.text"), "leaf", state));

        final var result = (BuiltNodes) info.finishBeanResult(builder);
        assertNull(original.getFirst());
        assertEquals("parent", result.getRows().getFirst().getText());
        assertEquals("leaf", result.getRows().getFirst().getChild().getText());
        assertSame(other, result.getRows().getLast());
    }

    @Test
    void builderReindexesAnImmutableSetAndRetainsEveryMemberAcrossDottedWrites() {
        final var info = ParserUtil.getBeanInfo(BuiltNodes.class);
        final Object builder = info.createBeanResult();
        final var first = new CheckedNode();
        final var second = new CheckedNode();
        final var nodes = ImmutableSet.wrap(new LinkedHashSet<>(List.of(first, second)));
        final var state = DottedPaths.setDirect(info, builder, info.getPropInfo("frozen"), nodes, null);
        final var path = DottedPaths.resolve(info, "frozen.text");
        assertTrue(DottedPaths.set(builder, path, "initial", state));
        assertTrue(DottedPaths.set(builder, path, "updated", state));

        final var result = (BuiltNodes) info.finishBeanResult(builder);
        assertEquals("updated", first.getText());
        assertNull(second.getText());
        assertEquals(List.of(first, second), List.copyOf(result.getFrozen()));
        assertTrue(result.getFrozen().contains(first));
        assertThrows(UnsupportedOperationException.class, result.getFrozen()::clear);
    }

    // ---- set / setLazy ----------------------------------------------------------------------------------------------

    @Test
    void deepPathsOnlyWriteBackDetachedChildren() {
        final var info = ParserUtil.getBeanInfo(Node.class);
        final List<PropInfo> chain = new ArrayList<>();
        final Node root = new Node();
        Node parent = root;

        for (int depth = 0; depth < 66; depth++) {
            parent.child = new Node();
            parent.copyOnRead = depth >= 64;
            parent = parent.child;
            chain.add(info.getPropInfo("child"));
        }

        chain.add(info.getPropInfo("text"));
        assertTrue(DottedPaths.set(root, chain, "value", null));

        parent = root;
        for (int depth = 0; depth < 66; depth++) {
            // A long bit mask aliases 64 and 65 to 0 and 1, triggering two unrelated setters.
            assertEquals(depth >= 64 ? 1 : 0, parent.writes, "depth " + depth);
            parent = parent.child;
        }

        assertEquals("value", parent.text);
    }

    @Test
    void missingListsAndNullFirstElementsReceiveThePopulatedChild() {
        final var info = ParserUtil.getBeanInfo(Node.class);
        final Node root = new Node();
        final var chain = info.getPropInfoChain("children.text");

        assertTrue(DottedPaths.set(root, chain, "value", null));
        assertEquals("value", root.children.getFirst().text);
        final Node second = new Node();
        root.children.set(0, null);
        root.children.add(second);
        assertTrue(DottedPaths.set(root, chain, "first", null));
        assertEquals("first", root.children.getFirst().text);
        assertSame(second, root.children.get(1));
    }

    @Test
    void validatingListSettersSeeTheFinalElementAndCopiesPreserveSiblings() {
        final var info = ParserUtil.getBeanInfo(CopyingList.class);
        final var root = new CopyingList();
        assertTrue(DottedPaths.set(root, info.getPropInfoChain("nodes.text"), "root", null));
        assertTrue(DottedPaths.set(root, info.getPropInfoChain("nodes.child.text"), "child", null));

        assertEquals(1, root.nodes.size());
        assertEquals("root", root.nodes.getFirst().text);
        assertEquals("child", root.nodes.getFirst().child.text);
    }

    @Test
    void skippedAndFailedWritesLeaveCollectionsUnchanged() {
        final var info = ParserUtil.getBeanInfo(ListOwner.class);
        final var root = new ListOwner();
        final var path = info.getPropInfoChain("rows.missing.text");
        assertTrue(DottedPaths.setLazy(root, path, () -> fail("No destination"), null));
        assertNull(root.rows);

        root.rows = new ArrayList<>();
        assertTrue(DottedPaths.setLazy(root, path, () -> fail("No destination"), null));
        assertTrue(root.rows.isEmpty());

        root.rows.add(null);
        assertThrows(IllegalStateException.class, () -> DottedPaths.setLazy(root, info.getPropInfoChain("rows.id"), () -> {
            throw new IllegalStateException();
        }, null));
        assertNull(root.rows.getFirst());
    }

    @Test
    void aCollectionSuffixUpdatesTheDetachedChildBeforeWriteBack() {
        final var info = ParserUtil.getBeanInfo(Node.class);
        final Node root = new Node();
        root.copyOnRead = true;
        root.child = new Node();

        assertTrue(DottedPaths.set(root, info.getPropInfoChain("child.children.text"), "value", null));
        assertEquals("value", root.child.children.getFirst().text);
    }

    @Test
    void nullReadOnlyIntermediateIsSkipped() {
        final var info = ParserUtil.getBeanInfo(ReadOnly.class);
        assertTrue(DottedPaths.set(new ReadOnly(), info.getPropInfoChain("missing.text"), "value", null));
    }

    @Test
    void lazyValueIsReadOnlyAtAnAssignableDestination() {
        final var info = ParserUtil.getBeanInfo(ReadOnly.class);
        final var root = new ReadOnly();
        final var reads = new AtomicInteger();
        for (final String path : List.of("missing.text", "missingChildren.text", "children.missing.text")) {
            assertTrue(DottedPaths.setLazy(root, info.getPropInfoChain(path), reads::incrementAndGet, null), path);
        }

        final var node = new Node();
        final var nodeInfo = ParserUtil.getBeanInfo(Node.class);
        node.members = new LinkedHashSet<>(List.of(new Node()));
        // An existing set must be rehashed by the adapter's regular path setter.
        assertFalse(DottedPaths.setLazy(node, nodeInfo.getPropInfoChain("members.text"), reads::incrementAndGet, null));
        assertEquals(0, reads.get());

        assertTrue(DottedPaths.setLazy(node, nodeInfo.getPropInfoChain("child.children.text"), () -> "value" + reads.incrementAndGet(), null));
        assertEquals("value1", node.getChild().getChildren().getFirst().getText());
        assertEquals(1, reads.get());
    }

    @Test
    void validatedChildrenOfExistingSetMembersArePopulatedBeforeRehashing() {
        final var info = ParserUtil.getBeanInfo(Group.class);
        final var group = new Group();
        final var member = group.members.getFirst();
        final var path = info.getPropInfoChain("members.child.text");
        if (!DottedPaths.set(group, path, "filled", null)) {
            info.setPropValue(group, "members.child.text", "filled");
        }
        assertEquals("filled", member.child.text);
        assertEquals(1, member.assignments);
        assertTrue(group.members.contains(member));
        assertEquals(1, group.members.size());
    }

    @Test
    void aMissingReadOnlyChildOfASetMemberSkipsDecodingAndPublication() {
        final var info = ParserUtil.getBeanInfo(Group.class);
        final var group = new Group();
        final var member = group.members.getFirst();
        final var path = info.getPropInfoChain("members.readOnly.missing.text");
        assertTrue(DottedPaths.setLazy(group, path, () -> fail("No destination"), null));
        assertNull(member.readOnly);
        assertTrue(group.members.contains(member));
    }

    @Test
    void newChildrenArePublishedOnlyAfterTheLeafHasBeenAssigned() {
        final var info = ParserUtil.getBeanInfo(Parent.class);
        final var parent = new Parent();
        final var path = info.getPropInfoChain("child.text");

        assertTrue(DottedPaths.set(parent, path, "filled", null));
        assertEquals("filled", parent.getChild().getText());
        assertEquals(1, parent.assignments);
    }

    @Test
    void failedOrSkippedColumnsDoNotAttachAnEmptyIntermediate() {
        final var info = ParserUtil.getBeanInfo(Parent.class);
        final var parent = new Parent();
        final var failure = new NumberFormatException("invalid");
        assertSame(failure, assertThrows(NumberFormatException.class, () -> DottedPaths.setLazy(parent, info.getPropInfoChain("child.text"), () -> {
            throw failure;
        }, null)));
        assertNull(parent.getChild());
        assertEquals(0, parent.assignments);

        assertTrue(DottedPaths.setLazy(parent, info.getPropInfoChain("readOnly.missing.text"), () -> fail("No writable destination"), null));
        assertNull(parent.getReadOnly());
    }

    @Test
    void eachChangedSetIsReindexedBeforeAnImmutableParentCopiesItsMembers() {
        final var root = new Forest();
        final var group = root.frozen.iterator().next();
        final var branch = group.branches.getFirst();
        final var path = DottedPaths.resolve(ParserUtil.getBeanInfo(Forest.class), "frozen.branches.nodes.text");

        assertTrue(DottedPaths.set(root, path, "a", null));
        assertTrue(DottedPaths.set(root, path, "b", null));
        assertEquals("b", branch.nodes.getFirst().getText());
        assertTrue(group.branches.contains(branch));
        assertSame(group, root.frozen.iterator().next());
        assertTrue(root.frozen.contains(group));
    }

    @Test
    void failedConversionsLeaveSetsIntactAndThrowingSettersRestoreEveryChangedHash() {
        final var root = new Forest();
        final var group = root.groups.iterator().next();
        final var branch = group.branches.getFirst();
        final var node = branch.nodes.getFirst();
        final var path = DottedPaths.resolve(ParserUtil.getBeanInfo(Forest.class), "groups.branches.nodes.text");
        final var failure = new NumberFormatException("conversion");

        assertSame(failure, assertThrows(NumberFormatException.class, () -> DottedPaths.setLazy(root, path, () -> {
            assertTrue(root.groups.contains(group));
            assertTrue(group.branches.contains(branch));
            throw failure;
        }, null)));
        assertNull(node.getText());

        // A user setter can change a field and then throw. Both enclosing hash codes have already changed.
        assertThrows(IllegalArgumentException.class, () -> DottedPaths.set(root, path, "fail", null));
        assertEquals("fail", node.getText());
        assertTrue(group.branches.contains(branch));
        assertTrue(root.groups.contains(group));
        assertTrue(DottedPaths.set(root, path, "retry", null));
        assertEquals("retry", node.getText());
    }

    @Test
    void anAddDisabledKeySetDoesNotLoseItsEntryOnAnUnsupportedWrite() {
        final var root = new Forest();
        final var group = new Tree();
        final var data = new LinkedHashMap<Tree, String>();
        data.put(group, "kept");
        root.groups = data.keySet();
        final var path = DottedPaths.resolve(ParserUtil.getBeanInfo(Forest.class), "groups.branches.nodes.text");

        assertThrows(UnsupportedOperationException.class, () -> DottedPaths.set(root, path, "ignored", null));
        assertEquals("kept", data.get(group));
        assertNull(group.branches.getFirst().nodes.getFirst().getText());
    }

    @Test
    void reindexingAnAddEnabledKeySetRetainsTheOriginalMapValue() {
        final var root = new Forest();
        final var group = new Tree();
        final var data = new ConcurrentHashMap<Tree, String>();
        data.put(group, "kept");
        root.groups = data.keySet("default");
        final var path = DottedPaths.resolve(ParserUtil.getBeanInfo(Forest.class), "groups.branches.nodes.text");

        assertTrue(DottedPaths.set(root, path, "updated", null));
        assertEquals("updated", group.branches.getFirst().nodes.getFirst().getText());
        assertEquals("kept", data.get(group));
        assertThrows(IllegalArgumentException.class, () -> DottedPaths.set(root, path, "fail", null));
        assertEquals("kept", data.get(group));
        assertEquals(1, data.size());
    }

    @Test
    void reindexingAnAddEnabledKeySetRejectsACollisionWithAnotherMapping() {
        final var root = new Node();
        final var data = new ConcurrentHashMap<Node, String>();
        final var left = new TextKey("left");
        final var right = new TextKey("right");
        data.put(left, "first");
        data.put(right, "second");
        root.setMembers(data.keySet("default"));

        // The map determines which key is visited first.
        final Node other = root.getMembers().iterator().next() == left ? right : left;
        final var path = DottedPaths.resolve(ParserUtil.getBeanInfo(Node.class), "members.child.text");
        assertThrows(IllegalArgumentException.class, () -> DottedPaths.set(root, path, other.getChild().getText(), null));
        assertEquals("left", left.getChild().getText());
        assertEquals("right", right.getChild().getText());
        assertEquals(Map.of(left, "first", right, "second"), data);
    }

    @Test
    void aCollisionInASetFromMapPreservesBothMembersAndTheirHashes() {
        final var root = new Node();
        final var path = DottedPaths.resolve(ParserUtil.getBeanInfo(Node.class), "members.child.text");
        for (final Set<Node> members : List.<Set<Node>> of(Collections.newSetFromMap(new ConcurrentHashMap<>()),
                Collections.newSetFromMap(new LinkedHashMap<>()), new LinkedHashSet<>(), new CopyOnWriteArraySet<>())) {
            final var left = new TextKey("left");
            final var right = new TextKey("right");
            members.add(left);
            members.add(right);
            root.setMembers(members);
            final var other = members.iterator().next() == left ? right : left;
            assertThrows(IllegalArgumentException.class, () -> DottedPaths.set(root, path, other.getChild().getText(), null));
            assertEquals("left", left.getChild().getText());
            assertEquals("right", right.getChild().getText());
            assertEquals(Set.of(new TextKey("left"), new TextKey("right")), members);
            assertTrue(members.contains(left));
            assertTrue(members.contains(right));
            assertTrue(DottedPaths.set(root, path, "updated", null));
            assertTrue(members.contains(new TextKey("updated")));
            assertEquals(2, members.size());
        }
    }

    @Test
    void aDirectSetMemberCollisionCannotBypassReinsertionChecks() {
        final var root = new Node();
        final Set<Node> members = Collections.newSetFromMap(new LinkedHashMap<>());
        final var left = new DirectKey("left");
        final var right = new DirectKey("right");
        members.add(left);
        members.add(right);
        root.setMembers(members);
        final var path = DottedPaths.resolve(ParserUtil.getBeanInfo(Node.class), "members.text");
        assertThrows(IllegalArgumentException.class, () -> DottedPaths.set(root, path, "right", null));
        assertEquals("left", left.getText());
        assertEquals(Set.of(new DirectKey("left"), new DirectKey("right")), members);
        assertTrue(members.contains(left));
        assertTrue(members.contains(right));
    }

    @Test
    void collisionAfterAThrowingSetterRestoresTheKeyAndPreservesTheSetterFailure() {
        final var root = new Node();
        final var left = new DirectKey("left") {
            @Override
            public void setText(final String text) {
                super.setText(text);
                if ("right".equals(text)) {
                    throw new IllegalStateException("setter failed");
                }
            }
        };
        final var right = new DirectKey("right");
        root.members = new LinkedHashSet<>(List.of(left, right));
        final var path = DottedPaths.resolve(ParserUtil.getBeanInfo(Node.class), "members.text");
        final var failure = assertThrows(IllegalStateException.class, () -> DottedPaths.set(root, path, "right", null));
        assertEquals("setter failed", failure.getMessage());
        assertEquals(1, failure.getSuppressed().length);
        assertTrue(failure.getSuppressed()[0] instanceof IllegalArgumentException);
        assertEquals("left", left.getText());
        assertEquals(Set.of(new DirectKey("left"), new DirectKey("right")), root.members);
    }

    @Test
    void aSetterFailureDuringRollbackDoesNotHideTheCollisionOrPreventReindexing() {
        final var setterFailure = new IllegalStateException("setter failed after restoring the value");
        final var member = new DirectKey("left") {
            @Override
            public void setText(final String text) {
                super.setText(text);
                if ("left".equals(text)) {
                    throw setterFailure;
                }
            }
        };
        // The changed member still fits in its own set, but its parent now matches the other group.
        final var group = new SlotKey();
        group.setMembers(new LinkedHashSet<>(List.of(member, new DirectKey("sibling"))));
        final var other = new SlotKey();
        other.setMembers(new LinkedHashSet<>(List.of(new DirectKey("right"))));
        final var root = new Node();
        root.setMembers(new LinkedHashSet<>(List.of(group, other)));
        final var path = DottedPaths.resolve(ParserUtil.getBeanInfo(Node.class), "members.members.text");

        final var collision = assertThrows(IllegalArgumentException.class, () -> DottedPaths.set(root, path, "right", null));
        assertEquals(1, collision.getSuppressed().length);
        assertSame(setterFailure, collision.getSuppressed()[0]);
        assertSame(member, group.getMembers().iterator().next());
        assertEquals(Set.of(new DirectKey("left"), new DirectKey("sibling")), group.getMembers());
        assertTrue(group.getMembers().contains(member));
        assertEquals(2, root.getMembers().size());
        assertTrue(root.getMembers().contains(group));
        assertTrue(root.getMembers().contains(other));
        assertTrue(DottedPaths.set(root, path, "retry", null));
        assertEquals("retry", member.getText());
    }

    @Test
    void anOuterCollisionReversesFirstElementInsertionsAndNullReplacements() {
        final var root = new Node();
        final var info = ParserUtil.getBeanInfo(Node.class);
        final var right = new SlotKey();
        right.setChildren(List.of(new DirectKey("right")));
        for (final String name : List.of("children", "members")) {
            final var path = DottedPaths.resolve(info, "members." + name + ".text");
            for (final boolean leadingNull : List.of(false, true)) {
                final var left = new SlotKey();
                if (name.equals("children")) {
                    left.setChildren(new ArrayList<>());
                } else {
                    left.setMembers(new LinkedHashSet<>());
                }
                final var original = left.entries();
                if (leadingNull) {
                    original.add(null);
                }
                root.members = new LinkedHashSet<>(List.of(left, right));
                assertThrows(IllegalArgumentException.class, () -> DottedPaths.set(root, path, "right", null));
                assertSame(original, left.entries());
                assertEquals(leadingNull ? Collections.singletonList(null) : List.of(), new ArrayList<>(original));
                assertEquals(2, root.members.size());
                assertTrue(root.members.contains(left));
                assertTrue(root.members.contains(right));
                assertTrue(DottedPaths.set(root, path, "retry", null));
                assertEquals("retry", left.firstText());
                assertTrue(root.members.contains(left));
            }
        }
    }

    @Test
    void nullLeadingMemberIsReplacedOnlyAfterTheNestedAssignmentSucceeds() {
        final var root = new Forest();
        final var other = new Tree();
        root.groups.clear();
        root.groups.add(null);
        root.groups.add(other);
        final var path = DottedPaths.resolve(ParserUtil.getBeanInfo(Forest.class), "groups.branches.nodes.text");
        assertThrows(IllegalArgumentException.class, () -> DottedPaths.set(root, path, "fail", null));
        assertNull(root.groups.iterator().next());

        assertTrue(DottedPaths.set(root, path, "first", null));
        assertEquals("first", root.groups.iterator().next().branches.getFirst().nodes.getFirst().getText());
        assertEquals(2, root.groups.size());
        assertTrue(root.groups.contains(other));
    }

    @Test
    void updatingAQueueHeadReordersEveryOccurrenceOfTheSameObject() {
        final var path = DottedPaths.resolve(ParserUtil.getBeanInfo(Schedule.class), "tasks.priority");
        for (final Queue<Task> queue : List.<Queue<Task>> of(new PriorityQueue<>(), new PriorityBlockingQueue<>(), new DelayQueue<>())) {
            final Schedule schedule = new Schedule();
            schedule.tasks = queue;
            final Task first = new Task(1);
            final Task next = new Task(2);
            queue.addAll(List.of(first, next, first));

            assertTrue(DottedPaths.set(schedule, path, 9, null));
            assertEquals(9, first.getPriority());
            assertSame(next, queue.peek());
            assertEquals(3, queue.size());

            // A setter may change its priority and then throw. A delayed task is still ineligible for poll().
            assertThrows(IllegalArgumentException.class, () -> DottedPaths.set(schedule, path, 13, null));
            assertEquals(13, next.getPriority());
            assertSame(first, queue.peek());
            assertEquals(3, queue.size());
            assertTrue(queue.remove(first));
            assertTrue(queue.remove(first));
            assertSame(next, queue.peek());
        }
    }

    @Test
    void anEqualReplacementInstalledDuringConversionIsNeverRemovedOrOverwritten() {
        final var path = DottedPaths.resolve(ParserUtil.getBeanInfo(Registry.class), "owners.child.text");
        final var backing = new ConcurrentHashMap<Owner, String>();
        final var keys = backing.keySet("default");
        for (final Set<Owner> members : List.of(new LinkedHashSet<Owner>(), Collections.synchronizedSet(new LinkedHashSet<Owner>()), keys)) {
            final boolean keySet = members == keys;
            final var entry = new Owner();
            final var replacement = new Owner();
            final var registry = new Registry();
            registry.owners = members;
            registry.owners.add(entry);
            assertThrows(ConcurrentModificationException.class, () -> DottedPaths.setLazy(registry, path, () -> {
                // A codec can run arbitrary user code between selection and reindexing.
                registry.owners.clear();
                if (keySet) {
                    backing.put(replacement, "replacement");
                } else {
                    registry.owners.add(replacement);
                }
                return "stale";
            }, null));
            assertEquals(1, registry.owners.size());
            assertSame(replacement, registry.owners.iterator().next());
            assertNull(entry.child.getText());
            assertNull(replacement.child.getText());
            if (keySet) {
                assertEquals("replacement", backing.get(replacement));
            }
        }
    }

    @Test
    void aWrappedKeySetCannotRestoreTheOriginalMapValue() {
        final var entry = new Owner();
        final var backing = new ConcurrentHashMap<Owner, String>();
        backing.put(entry, "stored");
        final var keys = backing.keySet("default");
        final var registry = new Registry();
        final var path = DottedPaths.resolve(ParserUtil.getBeanInfo(Registry.class), "owners.child.text");
        for (final var view : List.of(Collections.synchronizedSet(keys), Collections.checkedSet(keys, Owner.class))) {
            registry.owners = view;
            assertThrows(UnsupportedOperationException.class, () -> DottedPaths.set(registry, path, "changed", null));
            assertEquals("stored", backing.get(entry));
            assertNull(entry.child.getText());
        }
    }

    @Test
    void aReadOnlyOwnerOrAnIncompatibleCollectionTypeCannotAcceptAReplacementList() {
        final var root = new ReadOnly();
        final var child = root.getChildren().getFirst();
        final var path = DottedPaths.resolve(ParserUtil.getBeanInfo(ReadOnly.class), "children.children.id");
        assertThrows(UnsupportedOperationException.class, () -> DottedPaths.set(root, path, "unwritable", null));
        assertSame(child, root.getChildren().getFirst());
        assertTrue(child.getChildren().isEmpty());

        // A writable field may still require a specific immutable implementation.
        final var snapshot = new Snapshot();
        final var original = snapshot.children;
        final var text = DottedPaths.resolve(ParserUtil.getBeanInfo(Snapshot.class), "children.text");
        assertThrows(UnsupportedOperationException.class, () -> DottedPaths.set(snapshot, text, "unwritable", null));
        assertSame(original, snapshot.children);
        assertTrue(original.isEmpty());
    }

    @Test
    void writableListWithAnUnmodifiableEmptyDefaultAcceptsThePopulatedChild() {
        final var root = new Node();
        final var path = DottedPaths.resolve(ParserUtil.getBeanInfo(Node.class), "children.text");
        for (final List<Node> original : List.of(List.<Node> of(), Collections.<Node> emptyList())) {
            root.children = original;
            assertTrue(DottedPaths.set(root, path, "filled", null));
            assertEquals("filled", root.children.getFirst().text);
            assertTrue(original.isEmpty());
        }
    }

    @Test
    void writableSetCanReplaceAnUnmodifiableLeadingNullWithoutLosingItsOtherMembers() {
        final var root = new Node();
        final var kept = new Node();
        final var entries = new LinkedHashSet<Node>();
        entries.add(null);
        entries.add(kept);

        for (final String name : List.of("members.text", "members.child.text")) {
            root.members = Collections.unmodifiableSet(entries);
            final var path = DottedPaths.resolve(ParserUtil.getBeanInfo(Node.class), name);
            assertTrue(DottedPaths.set(root, path, "filled", null));
            assertEquals(2, root.members.size());
            final var first = root.members.iterator().next();
            assertEquals("filled", name.contains("child") ? first.child.text : first.text);
            assertTrue(root.members.contains(kept));
            assertFalse(root.members.contains(null));
            assertNull(entries.getFirst());
            assertNull(kept.text);
        }
    }

    @Test
    void detachedEmptyViewsAndUnmodifiableLeadingNullsAreReplacedByWritableOwners() {
        final var root = new EmptyView();
        final var path = DottedPaths.resolve(ParserUtil.getBeanInfo(EmptyView.class), "nodes.text");
        assertTrue(DottedPaths.set(root, path, "first", null));
        assertEquals("first", root.nodes.getFirst().text);

        final Node other = new Node();
        root.nodes = java.util.Arrays.asList(null, other);
        assertTrue(DottedPaths.set(root, path, "second", null));
        assertEquals("second", root.nodes.getFirst().text);
        assertSame(other, root.nodes.getLast());

        final var parent = new Node();
        parent.members = Set.of();
        assertTrue(DottedPaths.set(parent, DottedPaths.resolve(ParserUtil.getBeanInfo(Node.class), "members.text"), "set", null));
        assertEquals("set", parent.members.iterator().next().text);
    }

    @Test
    void nestedSetUpdatesSupportSnapshotAndMapBackedSetsAndRejectReadOnlyKeys() {
        final var registry = new Registry();
        final var path = DottedPaths.resolve(ParserUtil.getBeanInfo(Registry.class), "owners.child.text");
        for (final Set<Owner> owners : List.<Set<Owner>> of(new CopyOnWriteArraySet<>(), Collections.newSetFromMap(new ConcurrentHashMap<>()),
                new AppendOnlyOrder<>())) {
            final var first = new Owner();
            owners.add(first);
            registry.owners = owners;
            assertTrue(DottedPaths.set(registry, path, "changed", null));
            assertSame(first, owners.iterator().next());
            assertEquals("changed", first.child.getText());
        }

        final var data = new ConcurrentHashMap<Owner, String>();
        final var owner = new Owner();
        data.put(owner, "stored");
        registry.owners = data.keySet();
        assertThrows(UnsupportedOperationException.class, () -> DottedPaths.set(registry, path, "rejected", null));
        assertNull(owner.child.getText());
        assertEquals("stored", data.get(owner));
    }

    @Test
    void deepSetMembershipIsRestoredIterativelyOnSuccessAndFailure() {
        final var info = ParserUtil.getBeanInfo(Level.class);
        final var chain = new ArrayList<PropInfo>();
        final var root = new Level();
        Level leaf = root;
        for (int i = 0; i < 12_000; i++) {
            final Level next = new Level();
            leaf.nodes.add(next);
            leaf = next;
            chain.add(info.getPropInfo("nodes"));
        }
        chain.add(info.getPropInfo("value"));
        chain.add(ParserUtil.getBeanInfo(CheckedNode.class).getPropInfo("text"));

        assertTrue(DottedPaths.set(root, chain, "present", null));
        assertEquals("present", leaf.value.getText());
        assertThrows(IllegalArgumentException.class, () -> DottedPaths.set(root, chain, "fail", null));
        Level current = root;
        for (int i = 0; i < chain.size() - 2; i++) {
            current = current.nodes.getFirst();
        }
        assertSame(leaf, current);
        assertEquals("fail", leaf.value.getText());
    }

    @Test
    void cleanupFailuresDoNotHideAThrowingSetterOrPreventOuterRestoration() {
        final var root = new Level();
        final var nested = new Level();
        root.nodes.add(nested);
        final var rejected = new IllegalStateException("reinsertion");
        nested.nodes = new LinkedHashSet<>() {
            private static final long serialVersionUID = 1L;

            @Override
            public void addFirst(final Level element) {
                throw rejected;
            }
        };
        nested.nodes.add(new Level());

        final var path = DottedPaths.resolve(ParserUtil.getBeanInfo(Level.class), "nodes.nodes.value.text");
        final var primary = assertThrows(IllegalArgumentException.class, () -> DottedPaths.set(root, path, "fail", null));
        assertEquals("fail", primary.getMessage());
        assertEquals(List.of(rejected), List.of(primary.getSuppressed()));
        assertSame(nested, root.nodes.getFirst());
    }

    @Test
    void writingThroughAFreshListViewKeepsTheBackingListMutable() {
        final var bean = new ListView();
        final var path = DottedPaths.resolve(ParserUtil.getBeanInfo(ListView.class), "nodes.text");
        for (final boolean snapshot : List.of(false, true)) {
            bean.snapshot = snapshot;
            assertTrue(DottedPaths.set(bean, path, "updated", null));
            assertEquals("updated", bean.getNodes().getFirst().getText());
            bean.nodes.add(new Node());
        }
        assertEquals(3, bean.getNodes().size());
    }

    @Test
    void immutableListsRebuildOnlyWhenEmptyOrLeadingNullAndMutatePresentFirstElementInPlace() {
        final var owner = new ImmutableListOwner();
        final var path = DottedPaths.resolve(ParserUtil.getBeanInfo(ImmutableListOwner.class), "nodes.text");

        owner.nodes = com.landawn.abacus.util.ImmutableList.empty();
        assertTrue(DottedPaths.set(owner, path, "fromEmpty", null));
        assertEquals("fromEmpty", owner.nodes.getFirst().getText());

        owner.nodes = com.landawn.abacus.util.ImmutableList.wrap(Arrays.asList(null, new Node()));
        assertTrue(DottedPaths.set(owner, path, "fromNull", null));
        assertEquals("fromNull", owner.nodes.getFirst().getText());

        final var existing = new Node();
        final var list = com.landawn.abacus.util.ImmutableList.of(existing);
        owner.nodes = list;
        assertTrue(DottedPaths.set(owner, path, "inPlace", null));
        assertSame(list, owner.nodes);
        assertEquals("inPlace", existing.getText());
    }

    @Test
    void hashSetTreeSetAndCopyOnWriteRemovalPathsReindexAndDetectConcurrentChanges() {
        final var root = new Node();
        final var path = DottedPaths.resolve(ParserUtil.getBeanInfo(Node.class), "members.child.text");

        final var hashFirst = new TextKey("first");
        root.members = new HashSet<>(List.of(hashFirst, new TextKey("second")));
        assertTrue(DottedPaths.set(root, path, "changed", null));
        assertTrue(root.members.contains(new TextKey("changed")));

        final var sortedOwner = new SortedOwner();
        final var sortedFirst = new ComparableNode("a");
        sortedOwner.nodes = new TreeSet<>(List.of(sortedFirst, new ComparableNode("c")));
        final var sortedPath = DottedPaths.resolve(ParserUtil.getBeanInfo(SortedOwner.class), "nodes.text");
        assertTrue(DottedPaths.set(sortedOwner, sortedPath, "z", null));
        assertEquals("z", sortedFirst.getText());
        assertTrue(sortedOwner.nodes.contains(sortedFirst));

        final var registry = new Registry();
        final var regPath = DottedPaths.resolve(ParserUtil.getBeanInfo(Registry.class), "owners.child.text");
        final var cow = new CopyOnWriteArraySet<Owner>();
        cow.add(new Owner());
        registry.owners = cow;
        assertThrows(ConcurrentModificationException.class, () -> DottedPaths.setLazy(registry, regPath, () -> {
            cow.clear();
            cow.add(new Owner());
            return "stale";
        }, null));
    }

    @Test
    void customSetDetachRejectsUnexpectedAddOrFailedRemoval() {
        final var registry = new Registry();
        final var path = DottedPaths.resolve(ParserUtil.getBeanInfo(Registry.class), "owners.child.text");
        final var element = new Owner();

        registry.owners = new CustomDetachSet<>(element, true, true);
        assertThrows(ConcurrentModificationException.class, () -> DottedPaths.set(registry, path, "x", null));

        registry.owners = new CustomDetachSet<>(element, false, false);
        assertThrows(ConcurrentModificationException.class, () -> DottedPaths.set(registry, path, "x", null));
    }

    @Test
    void singleMemberCollisionAndSharedExceptionCleanupPathsPreserveFailures() {
        final var registry = new Registry();
        final var path = DottedPaths.resolve(ParserUtil.getBeanInfo(Registry.class), "owners.child.text");
        final var element = new Owner();

        // Single-member set (undo == null) rejecting reinsertion triggers rollback(null, failure).
        registry.owners = new RejectOnReinsertSet<>(element);
        assertThrows(IllegalArgumentException.class, () -> DottedPaths.set(registry, path, "updated", null));

        // Same single-member set when the leaf setter throws triggers catch-block MemberCollision with undo == null.
        final var nodeRoot = new Node();
        final var failing = new Node();
        failing.setChild(new DirectKey("initial") {
            @Override
            public void setText(final String text) {
                super.setText(text);
                throw new IllegalStateException("setter");
            }
        });
        nodeRoot.members = new RejectOnReinsertSet<>(failing);
        final var childPath = DottedPaths.resolve(ParserUtil.getBeanInfo(Node.class), "members.child.text");
        final var thrown = assertThrows(IllegalStateException.class, () -> DottedPaths.set(nodeRoot, childPath, "next", null));
        assertEquals(1, thrown.getSuppressed().length);
        assertTrue(thrown.getSuppressed()[0] instanceof IllegalArgumentException);

        // Identical exception thrown during restore (L461) and during rollback (L661) must not self-suppress.
        final var shared = new IllegalStateException("shared");
        final var selfRestoreRoot = new Node();
        final var selfRestoreNode = new Node();
        selfRestoreNode.setChild(new DirectKey("a") {
            @Override
            public void setText(final String text) {
                super.setText(text);
                throw shared;
            }
        });
        selfRestoreRoot.members = new LinkedHashSet<>() {
            private static final long serialVersionUID = 1L;

            @Override
            public void addFirst(final Node value) {
                throw shared;
            }
        };
        selfRestoreRoot.members.add(selfRestoreNode);
        assertSame(shared, assertThrows(IllegalStateException.class, () -> DottedPaths.set(selfRestoreRoot, childPath, "b", null)));
        assertEquals(0, shared.getSuppressed().length);

        final var sharedRollback = new IllegalStateException("shared-rollback");
        final var rollbackLeft = new DirectKey("left") {
            @Override
            public void setText(final String text) {
                super.setText(text);
                throw sharedRollback;
            }
        };
        final var rollbackRoot = new Node();
        rollbackRoot.members = new LinkedHashSet<>(List.of(rollbackLeft, new DirectKey("right")));
        final var nodePath = DottedPaths.resolve(ParserUtil.getBeanInfo(Node.class), "members.text");
        final var rollbackFailure = assertThrows(IllegalStateException.class, () -> DottedPaths.set(rollbackRoot, nodePath, "right", null));
        assertSame(sharedRollback, rollbackFailure);
        assertEquals(1, rollbackFailure.getSuppressed().length);
    }

    @Test
    void changingListGetterAndUnmodifiableNonListCollectionExerciseWriteBackAndReplacementGuards() {
        final var flaky = new FlakyListOwner();
        final var flakyPath = DottedPaths.resolve(ParserUtil.getBeanInfo(FlakyListOwner.class), "nodes.text");
        flaky.secondResult = null;
        assertTrue(DottedPaths.set(flaky, flakyPath, "afterNull", null));
        assertEquals(1, flaky.writes);

        flaky.secondResult = List.of();
        assertTrue(DottedPaths.set(flaky, flakyPath, "afterEmpty", null));
        assertEquals(2, flaky.writes);

        final var holder = new UnmodifiableQueueOwner();
        final var queuePath = DottedPaths.resolve(ParserUtil.getBeanInfo(UnmodifiableQueueOwner.class), "entries.text");
        assertThrows(UnsupportedOperationException.class, () -> DottedPaths.set(holder, queuePath, "x", null));
    }

    @Test
    void everyColumnReachesTheOnlyMemberOfACollectionBoundedByARawSuperclass() {
        for (final BoundedItems<?> owner : List.of(new RawItemSet(), new RawItemQueue())) {
            final var info = ParserUtil.getBeanInfo(owner.getClass());
            assertTrue(DottedPaths.set(owner, DottedPaths.resolve(info, "value.text"), "a", null));
            // The regular setter knows the property only as a collection of Object and would ignore this column.
            assertTrue(DottedPaths.set(owner, DottedPaths.resolve(info, "value.num"), 2, null));

            assertEquals(1, owner.value.size());
            final Item item = owner.value.iterator().next();
            assertEquals("a", item.text);
            assertEquals(2, item.num);
            assertTrue(owner.value.contains(item));
        }

        // A superclass with an explicit argument is still updated by the regular setter.
        final var typed = new TypedItemSet();
        final var info = ParserUtil.getBeanInfo(TypedItemSet.class);
        assertTrue(DottedPaths.set(typed, DottedPaths.resolve(info, "value.text"), "a", null));
        assertFalse(DottedPaths.set(typed, DottedPaths.resolve(info, "value.num"), 2, null));
    }

    @Test
    void plainBeanPathsMatchTheRegularBeanMapperAndKeepSetsIndexed() {
        final var info = ParserUtil.getBeanInfo(Item.class);
        final String[] segments = { "child", "children", "members", "queue" };
        final Random random = new Random(1216);
        int delegated = 0;

        for (int i = 0; i < 3000; i++) {
            final long seed = random.nextLong();
            final Item viaDottedPaths = generate(new Random(seed), 0);
            final Item viaBeanInfo = generate(new Random(seed), 0);

            final StringBuilder path = new StringBuilder();
            for (int depth = 1 + random.nextInt(4); depth > 0; depth--) {
                path.append(segments[random.nextInt(segments.length)]).append('.');
            }
            final boolean number = random.nextBoolean();
            path.append(number ? "num" : "text");
            final String name = path.toString();
            final Object value = number ? (Object) random.nextInt(100) : "v" + i;

            if (!DottedPaths.set(viaDottedPaths, DottedPaths.resolve(info, name), value, null)) {
                delegated++;
                info.setPropValue(viaDottedPaths, name, value, true);
            }
            info.setPropValue(viaBeanInfo, name, value, true);

            final String actual = dump(viaDottedPaths, 0);
            assertEquals(dump(viaBeanInfo, 0), actual, name);
            assertFalse(actual.contains("STALE"), name);
        }

        // The hand-off to the regular path setter is exercised as well.
        assertTrue(delegated > 0);
    }

    // ---- Helpers & fixtures -----------------------------------------------------------------------------------------

    private static Item generate(final Random random, final int depth) {
        final Item item = new Item();
        if (random.nextInt(3) == 0) {
            item.text = "t" + random.nextInt(9);
        }
        if (depth < 3) {
            if (random.nextInt(3) == 0) {
                item.child = generate(random, depth + 1);
            }
            switch (random.nextInt(5)) {
                case 1 -> item.children = new ArrayList<>();
                case 2 -> {
                    item.children = new ArrayList<>();
                    item.children.add(null);
                    if (random.nextBoolean()) {
                        item.children.add(generate(random, depth + 1));
                    }
                }
                case 3 -> item.children = new ArrayList<>(List.of(generate(random, depth + 1)));
                case 4 -> item.children = new ArrayList<>(List.of(generate(random, depth + 1), generate(random, depth + 1)));
                default -> {
                }
            }
            if (random.nextBoolean()) {
                item.queue = new ArrayDeque<>();
                if (random.nextBoolean()) {
                    item.queue.add(generate(random, depth + 1));
                }
            }
            switch (random.nextInt(4)) {
                case 1 -> item.members = new LinkedHashSet<>();
                case 2 -> item.members = new LinkedHashSet<>(List.of(generate(random, depth + 1)));
                case 3 -> {
                    item.members = new LinkedHashSet<>();
                    item.members.add(generate(random, depth + 1));
                    item.members.add(generate(random, depth + 1));
                }
                default -> {
                }
            }
        }
        return item;
    }

    private static String dump(final Object value, final int depth) {
        if (value == null) {
            return "null";
        }
        if (value instanceof final Item item) {
            return "Item(" + item.text + "," + item.num + ",child=" + dump(item.child, depth + 1) + ",children=" + dump(item.children, depth + 1) + ",members="
                    + dump(item.members, depth + 1) + ",queue=" + dump(item.queue, depth + 1) + ")";
        }
        final Collection<?> values = (Collection<?>) value;
        final StringBuilder result = new StringBuilder(values.getClass().getSimpleName());
        if (values instanceof final Set<?> set && !values.stream().allMatch(set::contains)) {
            result.append("!STALE");
        }
        result.append('[');
        for (final Object element : values) {
            result.append(dump(element, depth + 1)).append(';');
        }
        return result.append(']').toString();
    }

    public record View(Node writable) {
        public Node getComputed() {
            return new Node();
        }
    }

    public static class CaseColumns {
        @Column(name = "UPC")
        public String upper;
        @Column(name = "upc")
        public Long lower;
    }

    public static class AliasedPaths {
        @Column(name = "ROWS")
        public LinkedHashSet<CaseColumns> primary = new LinkedHashSet<>(List.of(new CaseColumns()));
        @Column(name = "rows")
        public LinkedHashSet<CaseColumns> secondary = new LinkedHashSet<>(List.of(new CaseColumns()));
    }

    public record Swapped(@Column(name = "right") String left, @Column(name = "left") String right) {
    }

    public static class Mixed {
        public String upc;
        @Column(name = "UPC")
        public String code;
        public String a;
        @Column(name = "a")
        public String b;
    }

    public static class MixedCaseShadow {
        public String upc;
        @Column(name = "UPC")
        public Long upper;
    }

    public static class MixedCaseShadowReverse {
        @Column(name = "UPC")
        public Long upper;
        public String upc;
    }

    public static class MixedCaseRoot {
        public MixedCaseShadow item;
        public MixedCaseShadowReverse reverseItem;
    }

    public static class BoundedBox<T extends Long> {
        public T id;
    }

    public static class BoundedBoxRoot {
        public BoundedBox<?> box;
        public List<BoundedBox<?>> boxes;
    }

    public static class MultipleOverrides {
        @Column(name = "UPC")
        public String upperUpc;
        @Column(name = "upc")
        public Long lowerUpc;
        @Column(name = "SKU")
        public String upperSku;
        @Column(name = "sku")
        public Long lowerSku;
        public String plain;
    }

    public static class MultipleOverridesRoot {
        public MultipleOverrides item;
    }

    @SuppressWarnings("rawtypes")
    public static class RawBoundedChild extends BoundedBox {
        public Node child;
    }

    public static class RawBoundedParentHolder {
        public RawBoundedChild rawChild;
    }

    public static class BoundedItems<T extends Collection<Item>> {
        public T value;
    }

    public static class BoundedItemSet<T extends Set<Item>> extends BoundedItems<T> {
    }

    @SuppressWarnings("rawtypes")
    public static class RawItemSet extends BoundedItemSet {
    }

    public static class TypedItemSet extends BoundedItemSet<Set<Item>> {
    }

    public static class BoundedItemQueue<T extends ArrayDeque<Item>> extends BoundedItems<T> {
    }

    @SuppressWarnings("rawtypes")
    public static class RawItemQueue extends BoundedItemQueue {
    }

    public static class RefreshableBean {
        public Node child;
    }

    public static class ImmutableListOwner {
        public com.landawn.abacus.util.ImmutableList<Node> nodes;
    }

    public static class SortedOwner {
        public TreeSet<ComparableNode> nodes;
    }

    public static class ComparableNode extends Node implements Comparable<ComparableNode> {
        public ComparableNode() {
        }

        public ComparableNode(final String text) {
            setText(text);
        }

        @Override
        public int compareTo(final ComparableNode other) {
            return String.valueOf(getText()).compareTo(String.valueOf(other.getText()));
        }
    }

    private static final class CustomDetachSet<E> extends AbstractSet<E> {
        private final E member;
        private final boolean addResult;
        private final boolean removeResult;

        CustomDetachSet(final E member, final boolean addResult, final boolean removeResult) {
            this.member = member;
            this.addResult = addResult;
            this.removeResult = removeResult;
        }

        @Override
        public Iterator<E> iterator() {
            return List.of(member).iterator();
        }

        @Override
        public int size() {
            return 1;
        }

        @Override
        public boolean add(final E e) {
            return addResult;
        }

        @Override
        public boolean remove(final Object o) {
            return removeResult;
        }
    }

    private static final class RejectOnReinsertSet<E> extends AbstractSet<E> {
        private final List<E> backing = new ArrayList<>();
        private boolean removed;

        RejectOnReinsertSet(final E initial) {
            backing.add(initial);
        }

        @Override
        public Iterator<E> iterator() {
            return backing.iterator();
        }

        @Override
        public int size() {
            return backing.size();
        }

        @Override
        public boolean add(final E e) {
            return false;
        }

        @Override
        public boolean remove(final Object o) {
            if (!removed && backing.remove(o)) {
                removed = true;
                return true;
            }
            return false;
        }
    }

    @AccessFieldByMethod
    public static class FlakyListOwner {
        private final List<Node> backing = new ArrayList<>(List.of(new Node()));
        private List<Node> secondResult;
        private int reads;
        private int writes;

        public List<Node> getNodes() {
            return (reads++ % 2 == 0) ? List.copyOf(backing) : secondResult;
        }

        public void setNodes(final List<Node> nodes) {
            writes++;
        }
    }

    public static class UnmodifiableQueueOwner {
        public Collection<Node> entries = Collections.unmodifiableCollection(new ArrayDeque<>());
    }

    public static final class FlexibleBuilt {
        private final Node coded;
        private final Node named;
        private final Node any;
        private final Node typed;
        private final Node fieldNode;

        private FlexibleBuilt(final Builder builder) {
            coded = builder.coded;
            named = builder.named;
            any = builder.any;
            typed = builder.typed;
            fieldNode = builder.fieldNode;
        }

        public Node getCoded() {
            return coded;
        }

        public Node getNamed() {
            return named;
        }

        public Node getAny() {
            return any;
        }

        public Node getTyped() {
            return typed;
        }

        public Node getFieldNode() {
            return fieldNode;
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private Node coded;
            private Node named;
            private Node any;
            private Node typed;
            public Node fieldNode;

            public Builder coded(final int code) {
                final Node n = new Node();
                n.setText(String.valueOf(code));
                coded = n;
                return this;
            }

            public Builder named(final String text) {
                final Node n = new Node();
                n.setText(text);
                named = n;
                return this;
            }

            public Builder any(final Object raw) {
                final Node n = new Node();
                n.setText(String.valueOf(raw));
                any = n;
                return this;
            }

            public Builder typed(final Node value) {
                typed = value;
                return this;
            }

            public FlexibleBuilt build() {
                return new FlexibleBuilt(this);
            }
        }
    }

    public static final class GenericBuilt<T> {
        private final T item;

        private GenericBuilt(final Builder<T> builder) {
            item = builder.item;
        }

        public T getItem() {
            return item;
        }

        public static <T> Builder<T> builder() {
            return new Builder<>();
        }

        public static final class Builder<T> {
            private T item;

            public Builder<T> item(final T value) {
                item = value;
                return this;
            }

            public GenericBuilt<T> build() {
                return new GenericBuilt<>(this);
            }
        }
    }

    @SuppressWarnings("unused")
    private static class GenericBuiltHolder {
        GenericBuilt<Node> generic;
    }

    public static final class BuiltNodes {
        private final String name;
        private final List<Node> rows;
        private final ImmutableSet<CheckedNode> frozen;

        private BuiltNodes(final Builder builder) {
            name = builder.name;
            rows = builder.rows;
            frozen = builder.frozen;
        }

        public String getName() {
            return name;
        }

        public List<Node> getRows() {
            return rows;
        }

        public ImmutableSet<CheckedNode> getFrozen() {
            return frozen;
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private String name;
            private List<Node> rows;
            private ImmutableSet<CheckedNode> frozen;

            public Builder name(final String value) {
                name = value;
                return this;
            }

            public Builder rows(final List<Node> value) {
                rows = value;
                return this;
            }

            public Builder frozen(final ImmutableSet<CheckedNode> value) {
                frozen = value;
                return this;
            }

            public BuiltNodes build() {
                return new BuiltNodes(this);
            }
        }
    }

    public static class Item {
        public Item child;
        public List<Item> children;
        public LinkedHashSet<Item> members;
        public ArrayDeque<Item> queue;
        public String text;
        public Integer num;

        // Value-based hash with identity equality: a changed member must be reindexed in its set.
        @Override
        public int hashCode() {
            return Objects.hashCode(text) * 31 + Objects.hashCode(num);
        }

        @Override
        public boolean equals(final Object other) {
            return this == other;
        }
    }

    public static class Snapshot {
        public ImmutableList<Node> children = ImmutableList.of();
    }

    public static class Level {
        public LinkedHashSet<Level> nodes = new LinkedHashSet<>();
        public CheckedNode value = new CheckedNode();
    }

    @AccessFieldByMethod
    public static class ListView {
        private boolean snapshot;
        private List<Node> nodes = new ArrayList<>(List.of(new Node()));

        public List<Node> getNodes() {
            return snapshot ? List.copyOf(nodes) : Collections.unmodifiableList(nodes);
        }

        public void setNodes(final List<Node> nodes) {
            this.nodes = nodes;
        }
    }

    @AccessFieldByMethod
    public static class EmptyView {
        private List<Node> nodes = new ArrayList<>();

        public List<Node> getNodes() {
            return Collections.unmodifiableList(nodes);
        }

        public void setNodes(final List<Node> nodes) {
            this.nodes = List.copyOf(nodes);
        }
    }

    private static final class AppendOnlyOrder<T> extends LinkedHashSet<T> {
        private static final long serialVersionUID = 1L;

        @Override
        public void addFirst(final T value) {
            throw new UnsupportedOperationException("explicit positioning");
        }
    }

    public static class Registry {
        public Set<Owner> owners;
    }

    public static class Owner {
        public Node child = new Node();

        @Override
        public boolean equals(final Object obj) {
            return obj instanceof Owner;
        }

        @Override
        public int hashCode() {
            return 1;
        }
    }

    public static class Schedule {
        public Queue<Task> tasks;
    }

    @AccessFieldByMethod
    public static class Task implements Delayed {
        private int priority;

        public Task() {
        }

        Task(final int priority) {
            this.priority = priority;
        }

        public int getPriority() {
            return priority;
        }

        public void setPriority(final int priority) {
            this.priority = priority;
            if (priority == 13) {
                throw new IllegalArgumentException("rejected priority");
            }
        }

        @Override
        public long getDelay(final TimeUnit unit) {
            return unit.convert(priority, TimeUnit.DAYS);
        }

        @Override
        public int compareTo(final Delayed other) {
            return Long.compare(getDelay(TimeUnit.NANOSECONDS), other.getDelay(TimeUnit.NANOSECONDS));
        }
    }

    public static class Collisions {
        public FixedNodes Aa;
        public List<Node> BB;
    }

    public static class Box<T> {
        public T value;
    }

    public static class Table<T> {
        public List<Box<T>> entries;
    }

    public static class Types {
        public Table<Long> numbers;
        public Table<String> words;
    }

    public static class Forest {
        public Set<Tree> groups = new LinkedHashSet<>(List.of(new Tree()));
        public ImmutableSet<Tree> frozen = ImmutableSet.of(new Tree());
    }

    public static class Tree {
        public LinkedHashSet<Branch> branches = new LinkedHashSet<>(List.of(new Branch()));

        @Override
        public int hashCode() {
            return branches.hashCode();
        }
    }

    public static class Branch {
        public FixedNodes nodes = new FixedNodes();

        @Override
        public int hashCode() {
            return nodes.hashCode();
        }
    }

    public static class FixedNodes extends ArrayList<CheckedNode> {
        private static final long serialVersionUID = 1L;

        public FixedNodes() {
            add(new CheckedNode());
        }
    }

    @AccessFieldByMethod
    public static class CheckedNode {
        private String text;

        public String getText() {
            return text;
        }

        public void setText(final String text) {
            this.text = text;
            if ("fail".equals(text)) {
                throw new IllegalArgumentException(text);
            }
        }

        @Override
        public int hashCode() {
            return text == null ? 0 : text.hashCode();
        }
    }

    public static class Group {
        public LinkedHashSet<Parent> members = new LinkedHashSet<>(List.of(new Parent()));
    }

    @AccessFieldByMethod
    public static class Parent {
        private Node child;
        private ReadOnly readOnly;
        private int assignments;

        public Node getChild() {
            return child;
        }

        public void setChild(final Node child) {
            assignments++;
            if (child.getText() == null) {
                throw new IllegalArgumentException("Expected a populated child");
            }
            this.child = new Node();
            this.child.setText(child.getText());
        }

        public ReadOnly getReadOnly() {
            return readOnly;
        }

        public void setReadOnly(final ReadOnly readOnly) {
            this.readOnly = readOnly;
        }

        @Override
        public int hashCode() {
            return child == null ? 0 : child.text.hashCode();
        }

        @Override
        public boolean equals(final Object other) {
            return this == other;
        }
    }

    @com.landawn.abacus.annotation.Entity
    @AccessFieldByMethod
    public static class ReadOnly {
        private final List<ReadOnly> children;
        private String id;

        public ReadOnly() {
            this(true);
        }

        private ReadOnly(final boolean root) {
            children = root ? List.of(new ReadOnly(false)) : List.of();
        }

        public List<ReadOnly> getChildren() {
            return children;
        }

        public List<Node> getMissingChildren() {
            return null;
        }

        public Node getMissing() {
            return null;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getId() {
            return id;
        }
    }

    public static class ListOwner {
        public List<ReadOnly> rows;
    }

    @AccessFieldByMethod
    public static class CopyingList {
        private List<Node> nodes;

        public List<Node> getNodes() {
            if (nodes == null) {
                return null;
            }

            final Node copy = new Node();
            copy.text = nodes.getFirst().text;
            copy.child = nodes.getFirst().child;
            return List.of(copy);
        }

        public void setNodes(final List<Node> nodes) {
            if (nodes.getFirst().text == null) {
                throw new IllegalArgumentException("Expected a populated list");
            }
            this.nodes = List.copyOf(nodes);
        }
    }

    private static class DirectKey extends Node {
        DirectKey(final String text) {
            super.setText(text);
        }

        @Override
        public boolean equals(final Object obj) {
            return obj instanceof final DirectKey other && getText().equals(other.getText());
        }

        @Override
        public int hashCode() {
            return getText().hashCode();
        }
    }

    private static final class SlotKey extends Node {
        Collection<Node> entries() {
            return getChildren() != null ? getChildren() : getMembers();
        }

        String firstText() {
            final Node first = entries().isEmpty() ? null : entries().iterator().next();
            return first == null ? "" : first.getText();
        }

        @Override
        public boolean equals(final Object obj) {
            return obj instanceof final SlotKey other && firstText().equals(other.firstText());
        }

        @Override
        public int hashCode() {
            return firstText().hashCode();
        }
    }

    private static final class TextKey extends Node {
        TextKey(final String text) {
            setChild(new Node());
            getChild().setText(text);
        }

        @Override
        public boolean equals(final Object obj) {
            return obj instanceof final TextKey other && getChild().getText().equals(other.getChild().getText());
        }

        @Override
        public int hashCode() {
            return getChild().getText().hashCode();
        }
    }

    @AccessFieldByMethod
    public static class Node {
        private Set<Node> members;
        private Node child;
        private List<Node> children;
        private String text;
        private boolean copyOnRead;
        private int writes;

        public Set<Node> getMembers() {
            return members;
        }

        public void setMembers(final Set<Node> members) {
            this.members = members;
        }

        public Node getChild() {
            if (!copyOnRead || child == null) {
                return child;
            }

            final Node copy = new Node();
            copy.child = child.child;
            copy.copyOnRead = child.copyOnRead;
            copy.text = child.text;
            copy.writes = child.writes;
            return copy;
        }

        public void setChild(final Node child) {
            this.child = child;
            writes++;
        }

        public List<Node> getChildren() {
            return children;
        }

        public void setChildren(final List<Node> children) {
            this.children = children;
        }

        public String getText() {
            return text;
        }

        public void setText(final String text) {
            this.text = text;
        }
    }
}
