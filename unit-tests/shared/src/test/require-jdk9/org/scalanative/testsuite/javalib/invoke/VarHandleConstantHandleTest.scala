package org.scalanative.testsuite.javalib.invoke

import java.lang.invoke.{MethodHandles, VarHandle}

import org.junit.Assert._
import org.junit.Test

import org.scalanative.testsuite.utils.AssertThrows.assertThrows

/** Handles kept in vals. On Native the optimizer knows which variable such a
 *  handle is for and compiles an access down to the operation on the field;
 *  what the access does must not change with it.
 */
class VarHandleConstantHandleTest {
  import VarHandleConstantHandleTest._

  @Test def eachHandleOfAKindOperatesOnItsOwnField(): Unit = {
    val first = new Counters
    val second = new Counters
    val a: Int = Counters.A.getAndAdd(first, 1)
    val b: Int = Counters.B.getAndAdd(first, 10)
    val c: Int = Counters.C.getAndAdd(first, 100)
    assertEquals(0, a + b + c)
    assertTrue(Counters.B.compareAndSet(first, 10, 20))
    assertFalse(Counters.C.compareAndSet(first, 10, 20))
    Counters.A.setVolatile(second, 7)
    assertEquals((1, 20, 100), first.values)
    assertEquals((7, 0, 0), second.values)
    val total: Long = Counters.TOTAL.getAndAdd(first, 5L)
    assertEquals(0L, total)
    assertEquals(5L, first.sum)
  }

  @Test def referenceOperandsMayBeNullOrOfASubclass(): Unit = {
    val node = new Node
    assertTrue(Node.NAME.compareAndSet(node, null, "first"))
    assertFalse(Node.NAME.compareAndSet(node, null, "second"))
    val name: String = Node.NAME.getAndSet(node, null)
    assertEquals("first", name)
    assertNull(node.currentName)

    val text: String = "text"
    Node.ITEM.set(node, text)
    assertTrue(
      Node.ITEM.compareAndSet(node, text, java.lang.Integer.valueOf(1))
    )
    val item: AnyRef = Node.ITEM.getVolatile(node)
    assertEquals(java.lang.Integer.valueOf(1), item)
    val witness: AnyRef = Node.ITEM.compareAndExchange(node, null, text)
    assertEquals(java.lang.Integer.valueOf(1), witness)
    assertEquals(java.lang.Integer.valueOf(1), node.currentItem)
  }

  @Test def operandsOfDifferentArrayTypesAreEachChecked(): Unit = {
    val node = new Node
    val strings = Array("a")
    val ints = Array(1)
    Node.NAMES.set(node, strings)
    // Only the expected value is an array of the variable's type.
    assertThrows(
      classOf[RuntimeException],
      Node.NAMES.compareAndSet(node, strings, ints)
    )
    assertSame(strings, node.currentNames)
    assertTrue(Node.NAMES.compareAndSet(node, strings, Array("b")))
  }

  @Test def receiverWrittenAsAnAnyRef(): Unit = {
    val counters = new Counters
    val previous: Int = Counters.A.getAndAdd(counters: AnyRef, 2)
    assertEquals(0, previous)
    assertTrue(Counters.A.compareAndSet(counters: AnyRef, 2, 3))
    // What is not an instance of the class of the field is found when the
    // access runs.
    val other: AnyRef = "text"
    assertThrows(
      classOf[ClassCastException], {
        val read: Int = Counters.A.getAndAdd(other, 1)
        read
      }
    )
    assertEquals((3, 0, 0), counters.values)
  }

  @Test def accessModesWithAMemoryOrder(): Unit = {
    val counters = new Counters
    Counters.A.setRelease(counters, 1)
    val acquired: Int = Counters.A.getAcquire(counters)
    Counters.B.setOpaque(counters, acquired + 1)
    val opaque: Int = Counters.B.getOpaque(counters)
    Counters.C.set(counters, opaque + 1)
    val plain: Int = Counters.C.get(counters)
    assertEquals((1, 2, 3), counters.values)
    assertEquals(3, plain)

    val node = new Node
    Node.NAME.setRelease(node, "released")
    val name: String = Node.NAME.getAcquire(node)
    assertEquals("released", name)
    Node.NAME.setOpaque(node, null)
    val none: String = Node.NAME.getOpaque(node)
    assertNull(none)
  }

  @Test def handleGivenToAMethodOperatesOnTheSameField(): Unit = {
    val counters = new Counters
    assertEquals(0, increment(Counters.A, counters))
    assertEquals(0, increment(Counters.B, counters))
    assertEquals(1, increment(Counters.A, counters))
    assertEquals((2, 1, 0), counters.values)
    assertTrue(replace(Node.NAME, new Node, null, "name"))
  }

  @Test def handlesOfAnInstanceAndOfALocalVal(): Unit = {
    val owner = new Owner
    val counters = new Counters
    val previous: Int = owner.handle.getAndAdd(counters, 3)
    assertEquals(0, previous)
    val local: VarHandle = MethodHandles
      .privateLookupIn(classOf[Counters], MethodHandles.lookup())
      .findVarHandle(classOf[Counters], "a", classOf[Int])
    val current: Int = local.getAndAdd(counters, 4)
    assertEquals(3, current)
    assertEquals((7, 0, 0), counters.values)
  }

  @Test def accessBeforeTheHandleIsAssignedFails(): Unit = {
    // The initializer of the object used its handle before assigning it.
    assertTrue(
      String.valueOf(ReadsEarly.early),
      ReadsEarly.early.isInstanceOf[NullPointerException]
    )
    val counters = new Counters
    val previous: Int = ReadsEarly.A.getAndAdd(counters, 2)
    assertEquals(0, previous)
    assertEquals((2, 0, 0), counters.values)
  }

  @Test def firstAccessInitializesTheObjectThatKeepsTheHandle(): Unit = {
    val counters = new Counters
    assertEquals(0, Initializations.count)
    val previous: Int = Tracked.A.getAndAdd(counters, 1)
    assertEquals(0, previous)
    assertEquals(1, Initializations.count)
    Tracked.A.setVolatile(counters, 5)
    assertEquals(1, Initializations.count)
    assertEquals((5, 0, 0), counters.values)
  }
}

object VarHandleConstantHandleTest {
  final class Counters {
    @volatile private var a: Int = 0
    @volatile private var b: Int = 0
    @volatile private var c: Int = 0
    @volatile private var total: Long = 0L
    def values: (Int, Int, Int) = (a, b, c)
    def sum: Long = total
  }

  object Counters {
    val A: VarHandle = MethodHandles
      .privateLookupIn(classOf[Counters], MethodHandles.lookup())
      .findVarHandle(classOf[Counters], "a", classOf[Int])
    val B: VarHandle = MethodHandles
      .privateLookupIn(classOf[Counters], MethodHandles.lookup())
      .findVarHandle(classOf[Counters], "b", classOf[Int])
    val C: VarHandle = MethodHandles
      .privateLookupIn(classOf[Counters], MethodHandles.lookup())
      .findVarHandle(classOf[Counters], "c", classOf[Int])
    val TOTAL: VarHandle = MethodHandles
      .privateLookupIn(classOf[Counters], MethodHandles.lookup())
      .findVarHandle(classOf[Counters], "total", classOf[Long])
  }

  final class Node {
    @volatile private var name: String = null
    @volatile private var item: AnyRef = null
    @volatile private var names: Array[String] = null
    // Scala keeps no field on the JVM for a private var that nothing reads.
    def currentName: String = name
    def currentItem: AnyRef = item
    def currentNames: Array[String] = names
  }

  object Node {
    val NAME: VarHandle = MethodHandles
      .privateLookupIn(classOf[Node], MethodHandles.lookup())
      .findVarHandle(classOf[Node], "name", classOf[String])
    val NAMES: VarHandle = MethodHandles
      .privateLookupIn(classOf[Node], MethodHandles.lookup())
      .findVarHandle(classOf[Node], "names", classOf[Array[String]])
    val ITEM: VarHandle = MethodHandles
      .privateLookupIn(classOf[Node], MethodHandles.lookup())
      .findVarHandle(classOf[Node], "item", classOf[Object])
  }

  final class Owner {
    val handle: VarHandle = MethodHandles
      .privateLookupIn(classOf[Counters], MethodHandles.lookup())
      .findVarHandle(classOf[Counters], "a", classOf[Int])
  }

  object Initializations {
    var count: Int = 0
  }

  /** Its initializer does more than make the handle. */
  object Tracked {
    Initializations.count += 1
    val A: VarHandle = MethodHandles
      .privateLookupIn(classOf[Counters], MethodHandles.lookup())
      .findVarHandle(classOf[Counters], "a", classOf[Int])
  }

  object ReadsEarly {
    private def use(): Throwable =
      try {
        val previous: Int = A.getAndAdd(new Counters, 1)
        new AssertionError("no failure, read " + previous)
      } catch {
        case failure: NullPointerException => failure
      }
    val early: Throwable = use()
    val A: VarHandle = MethodHandles
      .privateLookupIn(classOf[Counters], MethodHandles.lookup())
      .findVarHandle(classOf[Counters], "a", classOf[Int])
  }

  def increment(handle: VarHandle, counters: Counters): Int =
    handle.getAndAdd(counters, 1)

  def replace(
      handle: VarHandle,
      node: Node,
      expected: String,
      value: String
  ): Boolean =
    handle.compareAndSet(node, expected, value)
}
