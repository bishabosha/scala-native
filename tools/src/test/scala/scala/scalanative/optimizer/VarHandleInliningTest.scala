package scala.scalanative
package optimizer

import org.junit.Assert._
import org.junit._

import scala.scalanative.OptimizerSpec

/** An access through a VarHandle that is kept in a val is compiled to the
 *  operation on the field: nothing of the handle is left in the optimized code.
 *  Each test is one way of keeping or using a handle; they all check the code
 *  of `Test.main` after the optimizer, in a release mode.
 */
class VarHandleInliningTest extends OptimizerSpec {
  import VarHandleInliningTest._

  /** The handles of two fields in the vals of a companion object. */
  @Test def objectVals(): Unit = objectVals(build.Mode.releaseFast)
  @Test def objectValsReleaseFull(): Unit = objectVals(build.Mode.releaseFull)

  private def objectVals(mode: build.Mode): Unit =
    check(
      mode,
      s"""|$counter
          |object Counter {
          |  val COUNT: VarHandle = ${lookup("count", "Int")}
          |  val NAME: VarHandle = ${lookup("name", "String")}
          |}
          |object Test {
          |  $prelude
          |  def main(args: Array[String]): Unit = {
          |    val c = counter()
          |    val previous: Int = Counter.COUNT.getAndAdd(c, 1)
          |    val current: Int = Counter.COUNT.getVolatile(c)
          |    booleans ^= Counter.COUNT.compareAndSet(c, current, previous)
          |    booleans ^= Counter.NAME.compareAndSet(c, null, "name")
          |    val name: String = Counter.NAME.getAndSet(c, null)
          |    ints += previous + current
          |    references = name
          |  }
          |}
          |""".stripMargin
    ) { code =>
      code.assertAtomicCalls(
        "fetch_add_int",
        "load_int",
        "compare_exchange_strong_int",
        "compare_exchange_strong_intptr",
        "exchange_intptr"
      )
      code.assertNothingOfTheHandles()
      // The object does nothing but keep the handles: it is not loaded.
      code.assertNotLoaded("Counter$")
    }

  /** The JVM idiom: `private static final` fields of the class itself. */
  @Test def staticVals(): Unit =
    check(
      build.Mode.releaseFast,
      s"""|import scala.annotation.static
          |final class Counter {
          |  @volatile private var count: Int = 0
          |  @volatile private var name: String = null
          |  def increment(): Int = Counter.COUNT.getAndAdd(this, 1)
          |  def claim(name: String): Boolean = Counter.NAME.compareAndSet(this, null, name)
          |  def release(): String = { val old: String = Counter.NAME.getAndSet(this, null); old }
          |}
          |object Counter {
          |  @static private val COUNT: VarHandle = ${lookup("count", "Int")}
          |  @static private val NAME: VarHandle = ${lookup("name", "String")}
          |}
          |object Test {
          |  $prelude
          |  def main(args: Array[String]): Unit = {
          |    val c = counter()
          |    ints += c.increment()
          |    booleans ^= c.claim("name")
          |    references = c.release()
          |  }
          |}
          |""".stripMargin
    ) { code =>
      code.assertAtomicCalls(
        "fetch_add_int",
        "compare_exchange_strong_intptr",
        "exchange_intptr"
      )
      code.assertNothingOfTheHandles()
      code.assertNotLoaded("Counter$")
    }

  /** The handle is an argument of the method that uses it, as in a library that
   *  wraps handles: here plain methods, and extension methods of an opaque type
   *  that erases the type of the field.
   */
  @Test def handlesGivenToMethods(): Unit =
    check(
      build.Mode.releaseFast,
      s"""|$counter
          |object Counter {
          |  val COUNT: VarHandle = ${lookup("count", "Int")}
          |  val TOTAL: IntField[Counter] = IntField(${lookup("total", "Int")})
          |  val ITEM: RefField[Counter, String] = RefField(${lookup(
           "item",
           "Object"
         )})
          |}
          |object Plain {
          |  def add(handle: VarHandle, counter: Counter, delta: Int): Int =
          |    handle.getAndAdd(counter, delta)
          |  def set(handle: VarHandle, counter: Counter, expected: Int, value: Int): Boolean =
          |    handle.compareAndSet(counter, expected, value)
          |}
          |opaque type IntField[C <: AnyRef] = VarHandle
          |object IntField {
          |  inline def apply[C <: AnyRef](inline handle: VarHandle): IntField[C] = handle
          |  extension [C <: AnyRef](field: IntField[C]) {
          |    def get(owner: C): Int = field.getVolatile(owner: AnyRef)
          |    def getAndAdd(owner: C, delta: Int): Int = field.getAndAdd(owner: AnyRef, delta)
          |    def compareAndSet(owner: C, expected: Int, value: Int): Boolean =
          |      field.compareAndSet(owner: AnyRef, expected, value)
          |  }
          |}
          |opaque type RefField[C <: AnyRef, T] = VarHandle
          |object RefField {
          |  inline def apply[C <: AnyRef, T](inline handle: VarHandle): RefField[C, T] = handle
          |  extension [C <: AnyRef, T](field: RefField[C, T]) {
          |    def compareAndSet(owner: C, expected: T, value: T): Boolean =
          |      field.compareAndSet(owner: AnyRef, expected.asInstanceOf[AnyRef], value.asInstanceOf[AnyRef])
          |    def getAndSet(owner: C, value: T): T =
          |      (field.getAndSet(owner: AnyRef, value.asInstanceOf[AnyRef]): AnyRef).asInstanceOf[T]
          |  }
          |}
          |object Test {
          |  $prelude
          |  def main(args: Array[String]): Unit = {
          |    val c = counter()
          |    ints += Plain.add(Counter.COUNT, c, args.length)
          |    booleans ^= Plain.set(Counter.COUNT, c, 1, 2)
          |    val total = Counter.TOTAL.get(c)
          |    ints += Counter.TOTAL.getAndAdd(c, total)
          |    booleans ^= Counter.TOTAL.compareAndSet(c, total, 0)
          |    booleans ^= Counter.ITEM.compareAndSet(c, null, "item")
          |    references = Counter.ITEM.getAndSet(c, "other")
          |  }
          |}
          |""".stripMargin
    ) { code =>
      code.assertAtomicCalls(
        "fetch_add_int",
        "compare_exchange_strong_int",
        "load_int",
        "fetch_add_int",
        "compare_exchange_strong_int",
        "compare_exchange_strong_intptr",
        "exchange_intptr"
      )
      code.assertNothingOfTheHandles("Plain", "IntField", "RefField")
      code.assertNotLoaded("Counter$")
    }

  /** A handle in a val of an instance whose final fields are published safely,
   *  and in a local val. The instance is loaded from wherever it is kept, and
   *  its field may be read, but the access does not depend on what is read.
   */
  @Test def instanceAndLocalVals(): Unit =
    check(
      build.Mode.releaseFast,
      s"""|$counter
          |@scala.scalanative.annotation.safePublish final class Owner {
          |  val handle: VarHandle = ${lookup("count", "Int")}
          |}
          |object Test {
          |  $prelude
          |  @noinline def owner(): Owner = new Owner
          |  def main(args: Array[String]): Unit = {
          |    val c = counter()
          |    val o = owner()
          |    val first: Int = o.handle.getAndAdd(c, 1)
          |    val local: VarHandle = ${lookup("total", "Int")}
          |    val second: Int = local.getAndAdd(c, 2)
          |    booleans ^= local.compareAndSet(c, second, first)
          |    ints += first + second
          |  }
          |}
          |""".stripMargin
    ) { code =>
      code.assertAtomicCalls(
        "fetch_add_int",
        "fetch_add_int",
        "compare_exchange_strong_int"
      )
      code.assertNothingOfTheHandles(allowedLoads = Set("Owner"))
    }

  /** More handles than the optimizer would tell apart by testing their class,
   *  of several kinds of field, with the access modes in use.
   */
  @Test def manyHandlesKindsAndModes(): Unit =
    check(
      build.Mode.releaseFast,
      s"""|final class Counter {
          |  @volatile private var a: Int = 0
          |  @volatile private var b: Int = 0
          |  @volatile private var c: Int = 0
          |  @volatile private var d: Int = 0
          |  @volatile private var e: Int = 0
          |  @volatile private var wide: Long = 0L
          |  @volatile private var flag: Boolean = false
          |  @volatile private var text: CharSequence = null
          |  @volatile private var item: AnyRef = null
          |}
          |object Counter {
          |  val A: VarHandle = ${lookup("a", "Int")}
          |  val B: VarHandle = ${lookup("b", "Int")}
          |  val C: VarHandle = ${lookup("c", "Int")}
          |  val D: VarHandle = ${lookup("d", "Int")}
          |  val E: VarHandle = ${lookup("e", "Int")}
          |  val WIDE: VarHandle = ${lookup("wide", "Long")}
          |  val FLAG: VarHandle = ${lookup("flag", "Boolean")}
          |  val TEXT: VarHandle = ${lookup("text", "CharSequence")}
          |  val ITEM: VarHandle = ${lookup("item", "Object")}
          |}
          |object Test {
          |  $prelude
          |  def main(args: Array[String]): Unit = {
          |    val c = counter()
          |    val a: Int = Counter.A.getAndAdd(c, 1)
          |    Counter.B.setVolatile(c, a)
          |    val b: Int = Counter.C.getVolatile(c)
          |    val witness: Int = Counter.D.compareAndExchange(c, a, b)
          |    val bits: Int = Counter.E.getAndBitwiseOr(c, 4)
          |    Counter.E.setRelease(c, bits)
          |    val acquired: Int = Counter.A.getAcquire(c)
          |    booleans ^= Counter.B.weakCompareAndSet(c, acquired, witness)
          |    val wide: Long = Counter.WIDE.getAndAdd(c, 2L)
          |    booleans ^= Counter.WIDE.compareAndSet(c, wide, 0L)
          |    booleans ^= Counter.FLAG.compareAndSet(c, false, true)
          |    val flag: Boolean = Counter.FLAG.getAndSet(c, false)
          |    // an operand of a subclass of the field's type, and a null
          |    val text: String = "text"
          |    booleans ^= Counter.TEXT.compareAndSet(c, null, text)
          |    Counter.TEXT.setVolatile(c, text)
          |    val item: AnyRef = Counter.ITEM.getAndSet(c, text)
          |    val seen: AnyRef = Counter.ITEM.getVolatile(c)
          |    ints += a + b + witness + bits + acquired + wide.toInt
          |    booleans ^= flag
          |    references = if (item == null) seen else item
          |  }
          |}
          |""".stripMargin
    ) { code =>
      code.assertAtomicCalls(
        "fetch_add_int",
        "store_int",
        "load_int",
        "compare_exchange_strong_int",
        "fetch_or_int",
        "store_release_int",
        "load_acquire_int",
        "compare_exchange_weak_int",
        "fetch_add_llong",
        "compare_exchange_strong_llong",
        "compare_exchange_strong_bool",
        "exchange_bool",
        "compare_exchange_strong_intptr",
        "store_intptr",
        "exchange_intptr",
        "load_intptr"
      )
      code.assertNothingOfTheHandles()
      code.assertNotLoaded("Counter$")
    }

  /** The object that keeps the handle does something else when it is
   *  initialized, after the handle is assigned: it is still loaded for that,
   *  but only for that.
   */
  @Test def objectWithOtherInitialization(): Unit =
    check(
      build.Mode.releaseFast,
      s"""|$counter
          |object Registry {
          |  var registered: Int = 0
          |  @noinline def register(): Unit = registered += 1
          |}
          |object Counter {
          |  val COUNT: VarHandle = ${lookup("count", "Int")}
          |  Registry.register()
          |}
          |object Test {
          |  $prelude
          |  def main(args: Array[String]): Unit = {
          |    val c = counter()
          |    val previous: Int = Counter.COUNT.getAndAdd(c, 1)
          |    booleans ^= Counter.COUNT.compareAndSet(c, previous, 0)
          |    ints += previous
          |  }
          |}
          |""".stripMargin
    ) { code =>
      code.assertAtomicCalls("fetch_add_int", "compare_exchange_strong_int")
      code.assertNothingOfTheHandles()
      assertTrue(
        "the object must still be initialized" + code.context,
        code.ops.contains(nir.Op.Module(nir.Global.Top("Counter$")))
      )
    }

  /** The optimizer does not process a method that has an exception handler. An
   *  access written in one, here also through the inline methods of a wrapper,
   *  is a call of a method that is the operation on the field.
   */
  @Test def methodsWithExceptionHandlers(): Unit = {
    Assume.assumeTrue(
      "only the Scala 3 plugin defines a class for each lookup",
      scala.util.Properties.versionNumberString.startsWith("3.")
    )
    optimize(
      entry = "Test",
      sources = Map(
        "Test.scala" ->
          s"""|import java.lang.invoke.{MethodHandles, VarHandle}
              |opaque type Flag[C <: AnyRef] = VarHandle
              |object Flag {
              |  inline def apply[C <: AnyRef](inline handle: VarHandle): Flag[C] = handle
              |  extension [C <: AnyRef](field: Flag[C]) {
              |    inline def enter(owner: C): Boolean = field.compareAndSet(owner: AnyRef, false, true)
              |    inline def leave(owner: C): Unit = field.setRelease(owner: AnyRef, false)
              |  }
              |}
              |final class Counter {
              |  @volatile private var count: Int = 0
              |  @volatile private var entered: Boolean = false
              |  @noinline def direct(body: Runnable): Int =
              |    try { body.run(); Counter.COUNT.getAndAdd(this, 1) }
              |    finally Counter.COUNT.setVolatile(this, 0)
              |  @noinline def wrapped(body: Runnable): Unit = {
              |    if (!Counter.ENTERED.enter(this)) throw new IllegalStateException
              |    try body.run()
              |    finally Counter.ENTERED.leave(this)
              |  }
              |}
              |object Counter {
              |  val COUNT: VarHandle = ${lookup("count", "Int")}
              |  val ENTERED: Flag[Counter] = Flag(${lookup(
               "entered",
               "Boolean"
             )})
              |}
              |object Test {
              |  $prelude
              |  def main(args: Array[String]): Unit = {
              |    val c = counter()
              |    val body: Runnable = () => ints += 1
              |    ints += c.direct(body)
              |    c.wrapped(body)
              |  }
              |}
              |""".stripMargin
      ),
      setupConfig = _.withMode(build.Mode.releaseFast).withMultithreading(true)
    ) {
      case (_, result) =>
        def named(owner: String, name: String) = result.defns.collect {
          case defn: nir.Defn.Define
              if defn.name.top.id == owner && (defn.name.sig.unmangled match {
                case nir.Sig.Method(id, _, _) => id.startsWith(name)
                case _                        => false
              }) =>
            defn
        }
        List("direct" -> 2, "wrapped" -> 2).foreach {
          case (name, accesses) =>
            val Seq(method) = named("Counter", name)
            assertFalse(
              s"the fixture must not be optimized: $name",
              method.attrs.opt == nir.Attr.DidOpt
            )
            val code = new Code(method)
            // Each access is one call, of a method of this class, and the
            // handle is neither read nor dispatched on here.
            assertEquals(
              s"accesses of $name" + code.context,
              accesses,
              code.callsOf("Counter", "varHandleAccess")
            )
            code.assertNoHandleProtocol()
        }
        val accesses = named("Counter", "varHandleAccess").map(new Code(_))
        assertEquals(4, accesses.size)
        accesses.foreach(_.assertNothingOfTheHandles())
        assertEquals(
          List(
            "compare_exchange_strong_bool",
            "fetch_add_int",
            "store_int",
            "store_release_bool"
          ),
          accesses.flatMap(_.atomicOperations).sorted.toList
        )
        // The receiver has its class where the access is written, also
        // where a wrapper passes it as an AnyRef: it is not cast.
        accesses.foreach { code =>
          assertEquals(
            "casts" + code.context,
            Nil,
            code.ops.collect { case op: nir.Op.As => op }.toList
          )
        }
    }
  }

  /** One source for the JVM and Native, as a library writes it: the lookup in
   *  an inline method, from the ClassTag of a type parameter and the name in a
   *  type; the handle behind an opaque type in a `@static val`; inline
   *  accessors.
   */
  @Test def inlineLookupInAStaticVal(): Unit =
    check(
      build.Mode.releaseFast,
      s"""|import scala.annotation.static
          |import scala.compiletime.{constValue, summonInline}
          |import scala.reflect.ClassTag
          |opaque type IntField[C <: AnyRef, N <: String & Singleton] = VarHandle
          |object IntField {
          |  inline def apply[C <: AnyRef, N <: String & Singleton](
          |      inline read: C => Int,
          |      inline write: (C, Int) => Unit
          |  ): IntField[C, N] = {
          |    val owner = summonInline[ClassTag[C]].runtimeClass
          |    MethodHandles.privateLookupIn(owner, MethodHandles.lookup()).findVarHandle(owner, constValue[N], classOf[Int])
          |  }
          |  extension [C <: AnyRef, N <: String & Singleton](field: IntField[C, N]) {
          |    inline def get(owner: C): Int = field.getVolatile(owner: AnyRef)
          |    inline def compareAndSet(owner: C, expected: Int, value: Int): Boolean =
          |      field.compareAndSet(owner: AnyRef, expected, value)
          |  }
          |}
          |final class Counter {
          |  @volatile private var count: Int = 0
          |  def increment(): Boolean = {
          |    val current = Counter.Count.get(this)
          |    Counter.Count.compareAndSet(this, current, current + 1)
          |  }
          |}
          |object Counter {
          |  @static private val Count = IntField[Counter, "count"](_.count, _.count = _)
          |}
          |object Test {
          |  $prelude
          |  def main(args: Array[String]): Unit = {
          |    val c = counter()
          |    booleans ^= c.increment()
          |  }
          |}
          |""".stripMargin
    ) { code =>
      code.assertAtomicCalls("load_int", "compare_exchange_strong_int")
      code.assertNothingOfTheHandles()
      code.assertNotLoaded("Counter$")
    }

  /** The object that keeps `@static` handles also has vals of its own, which
   *  its constructor allocates and stores without calling anything: loading it
   *  gives nothing the chance to read a handle before it is assigned.
   */
  @Test def staticValsBesideOtherVals(): Unit =
    check(
      build.Mode.releaseFast,
      s"""|import scala.annotation.static
          |final class Box(val value: Int)
          |object Registry { var last: AnyRef = null }
          |final class Counter {
          |  @volatile private var count: Int = 0
          |  def increment(): Int = Counter.COUNT.getAndAdd(this, 1)
          |}
          |object Counter {
          |  @static private val COUNT: VarHandle = ${lookup("count", "Int")}
          |  val Done: scala.util.Try[Unit] = scala.util.Success(())
          |  val One: Box = new Box(1)
          |  // a store to another object: the constructor is not without effect
          |  Registry.last = "Counter"
          |}
          |object Test {
          |  $prelude
          |  def main(args: Array[String]): Unit = {
          |    val c = counter()
          |    ints += c.increment()
          |  }
          |}
          |""".stripMargin
    ) { code =>
      code.assertAtomicCalls("fetch_add_int")
      code.assertNothingOfTheHandles()
    }

  /** The access modes that name a memory order are instructions too: neither
   *  the load or the store nor the order is a call of a C function.
   */
  @Test def accessModesWithAMemoryOrder(): Unit =
    check(
      build.Mode.releaseFast,
      s"""|$counter
          |object Counter {
          |  val COUNT: VarHandle = ${lookup("count", "Int")}
          |  val NAME: VarHandle = ${lookup("name", "String")}
          |}
          |object Test {
          |  $prelude
          |  def main(args: Array[String]): Unit = {
          |    val c = counter()
          |    val acquired: Int = Counter.COUNT.getAcquire(c)
          |    Counter.COUNT.setRelease(c, acquired + 1)
          |    val opaque: Int = Counter.COUNT.getOpaque(c)
          |    Counter.COUNT.setOpaque(c, opaque + 1)
          |    val name: String = Counter.NAME.getAcquire(c)
          |    Counter.NAME.setRelease(c, name)
          |    // an order already given to a C function is still recognized
          |    val added: Int = Counter.COUNT.getAndAddAcquire(c, 1)
          |    val again: Int = Counter.COUNT.getAcquire(c)
          |    ints += acquired + opaque + added + again
          |  }
          |}
          |""".stripMargin
    ) { code =>
      code.assertAtomicCalls(
        "load_acquire_int",
        "store_release_int",
        "load_monotonic_int",
        "store_monotonic_int",
        "load_acquire_intptr",
        "store_release_intptr",
        "fetch_add_explicit_int",
        "load_acquire_int"
      )
      code.assertNothingOfTheHandles()
    }

  /** The Java library keeps handles too, and is compiled with the classes of
   *  the handles in the same compilation: the counter of thread names.
   */
  @Test def handlesOfTheJavaLibrary(): Unit = {
    Assume.assumeTrue(
      "only the Scala 3 plugin defines a class for each lookup",
      scala.util.Properties.versionNumberString.startsWith("3.")
    )
    optimize(
      entry = "Test",
      sources = Map(
        "Test.scala" ->
          """|object Test {
             |  def main(args: Array[String]): Unit =
             |    println(new Thread().getName)
             |}
             |""".stripMargin
      ),
      setupConfig = _.withMode(build.Mode.releaseFast).withMultithreading(true)
    ) {
      case (_, result) =>
        val methods = result.defns.collect {
          case defn: nir.Defn.Define => new Code(defn)
        }
        // Wherever the counter is advanced, it is the operation on the field.
        val advancing = methods.filter(_.ops.exists {
          case nir.Op.Field(_, name) =>
            name.top.id == "java.lang.Thread$Numbering"
          case _ => false
        })
        assertTrue("the counter must be in the program", advancing.nonEmpty)
        advancing.foreach { code =>
          assertEquals(
            "operations on the counter" + code.context,
            List("fetch_add_llong"),
            code.atomicOperations.filter(_.endsWith("llong")).distinct.toList
          )
        }
        methods.foreach { code =>
          assertEquals(
            "reads of the handle" + code.context,
            Nil,
            code.ops.collect {
              case op @ nir.Op.Fieldload(_, _, name)
                  if name.top.id == "java.lang.Thread$Numbering$" =>
                op
            }.toList
          )
        }
    }
  }

  /** A handle that could be read before it is assigned is not taken for
   *  granted: the object that keeps it runs other code first, or its instance
   *  can reach another thread unsynchronized. The access then goes through the
   *  handle as it is found, null included.
   */
  @Test def handlesThatMayBeReadBeforeTheyAreAssigned(): Unit =
    check(
      build.Mode.releaseFast,
      s"""|$counter
          |object Registry {
          |  var registered: Int = 0
          |  @noinline def register(): Unit = registered += 1
          |}
          |object RunsFirst {
          |  Registry.register()
          |  val COUNT: VarHandle = ${lookup("count", "Int")}
          |}
          |final class Unpublished {
          |  val handle: VarHandle = ${lookup("total", "Int")}
          |}
          |object Test {
          |  $prelude
          |  @noinline def unpublished(): Unpublished = new Unpublished
          |  def main(args: Array[String]): Unit = {
          |    val c = counter()
          |    val first: Int = RunsFirst.COUNT.getAndAdd(c, 1)
          |    val second: Int = unpublished().handle.getAndAdd(c, 1)
          |    ints += first + second
          |  }
          |}
          |""".stripMargin
    ) { code =>
      // Neither access became the bare operation here: the one through the
      // object is left to its own method, which is not small enough to be
      // inlined while it goes through the handle, and the other reads the
      // handle of the instance.
      assertEquals(
        "access through the object" + code.context,
        1,
        code.callsOf("Test$", "varHandleAccess")
      )
      assertEquals(
        "handle of the instance read" + code.context,
        1,
        code.ops.count {
          case nir.Op.Fieldload(_, _, name) => name.top.id == "Unpublished"
          case _                            => false
        }
      )
      assertTrue(
        "dispatch on the handle of the instance" + code.context,
        code.ops.exists {
          case nir.Op.Method(nir.Of(ty: nir.Type.Ref), _) =>
            ty.name.id.contains("VarHandle")
          case _ => false
        }
      )
    }

  private def check(mode: build.Mode, source: String)(
      assertions: Code => Unit
  ): Unit = {
    Assume.assumeTrue(
      "only the Scala 3 plugin defines a class for each lookup",
      scala.util.Properties.versionNumberString.startsWith("3.")
    )
    optimize(
      entry = "Test",
      sources = Map(
        "Test.scala" -> ("import java.lang.invoke.{MethodHandles, VarHandle}\n" + source)
      ),
      // without threads the atomic operations stay calls of the C functions
      setupConfig = _.withMode(mode).withMultithreading(true)
    ) {
      case (_, result) => assertions(new Code(findEntry(result.defns).get))
    }
  }
}

object VarHandleInliningTest {

  /** A class with fields to operate on. */
  private val counter =
    """|final class Counter {
       |  @volatile private var count: Int = 0
       |  @volatile private var total: Int = 0
       |  @volatile private var name: String = null
       |  @volatile private var item: AnyRef = null
       |}""".stripMargin

  private def lookup(field: String, tpe: String) =
    s"""MethodHandles.privateLookupIn(classOf[Counter], MethodHandles.lookup()).findVarHandle(classOf[Counter], "$field", classOf[$tpe])"""

  /** A receiver the optimizer knows nothing about, and where results go. */
  private val prelude =
    """|@noinline def counter(): Counter = new Counter
       |  var ints: Int = 0
       |  var booleans: Boolean = false
       |  var references: AnyRef = null""".stripMargin

  /** The optimized code of the entry point. */
  private final class Code(entry: nir.Defn.Define) {
    val ops: Seq[nir.Op] = entry.insts.collect {
      case nir.Inst.Let(_, op, _) => op
    }
    def context: String = "\n" + entry.show

    private val calls = ops.collect {
      case nir.Op.Call(_, nir.Val.Global(name: nir.Global.Member, _), _) =>
        name
    }

    /** The atomic operations are these, in this order: the calls of the C
     *  functions, named as they are without their prefix, and the sequentially
     *  consistent loads and stores, which are instructions and are named here
     *  as the functions they are used instead of.
     */
    private val atomicPrefix = "scalanative_atomic_"
    private def atomicFunction(name: nir.Global.Member): Option[String] =
      if (!name.sig.isExtern) None
      else
        name.sig.unmangled match {
          case nir.Sig.Extern(id)
              if id.startsWith(atomicPrefix) && !id.contains("memory_order") =>
            Some(id.stripPrefix(atomicPrefix))
          case _ => None
        }

    def atomicOperations: Seq[String] = {
      def suffix(ty: nir.Type) = ty match {
        case nir.Type.Bool       => "bool"
        case nir.Type.Int        => "int"
        case nir.Type.Long       => "llong"
        case _: nir.Type.RefKind => "intptr"
        case other               => other.show
      }
      // A sequentially consistent one is named as the function without an
      // order, another one with its order.
      def order(order: nir.MemoryOrder) = order match {
        case nir.MemoryOrder.SeqCst => ""
        case other                  => other.show.toLowerCase + "_"
      }
      ops.flatMap {
        case nir.Op.Call(_, nir.Val.Global(name: nir.Global.Member, _), _) =>
          atomicFunction(name)
        // unordered: the slot of the expected value of a compare-and-set
        case nir.Op.Load(ty, _, Some(memoryOrder))
            if memoryOrder != nir.MemoryOrder.Unordered =>
          Some("load_" + order(memoryOrder) + suffix(ty))
        case nir.Op.Store(ty, _, _, Some(memoryOrder))
            if memoryOrder != nir.MemoryOrder.Unordered =>
          Some("store_" + order(memoryOrder) + suffix(ty))
        case _ => None
      }
    }

    /** The number of methods of `owner` named `name...` that are called; a
     *  `finally` is there twice, for the normal and the exceptional path.
     */
    def callsOf(owner: String, name: String): Int = calls
      .filter { called =>
        called.top.id == owner && (called.sig.unmangled match {
          case nir.Sig.Method(id, _, _) => id.startsWith(name)
          case _                        => false
        })
      }
      .distinct
      .size

    /** No call or dispatch into the classes of the handles. */
    def assertNoHandleProtocol(): Unit = {
      assertEquals(
        "calls through a handle" + context,
        Nil,
        calls.filter(_.top.id.contains("VarHandle")).toList
      )
      assertEquals(
        "dispatch on a handle" + context,
        Nil,
        ops.collect {
          case op @ nir.Op.Method(nir.Of(ty: nir.Type.Ref), _)
              if ty.name.id.contains("VarHandle") ||
                ty.name.id.contains("$anon$") =>
            op
        }.toList
      )
    }

    def assertAtomicCalls(expected: String*): Unit = {
      val atomic = atomicOperations
      def function(name: nir.Global.Member) = atomicFunction(name)
      assertEquals(
        "atomic operations" + context,
        expected.toList,
        atomic.toList
      )
      // A sequentially consistent load or store is not a call.
      assertEquals(
        "calls for a load or a store" + context,
        Nil,
        calls
          .flatMap(function)
          .filter { id =>
            (id.startsWith("load_") || id.startsWith("store_")) &&
            !id.contains("explicit_")
          }
          .toList
      )
    }

    /** No call of the access protocol or of a method the handle was given to,
     *  no dispatch, no allocation of a pointer, and no load of a handle other
     *  than from the classes in `allowedLoads`.
     */
    def assertNothingOfTheHandles(wrappers: String*): Unit =
      assertNothingOfTheHandles(Set.empty[String], wrappers: _*)

    def assertNothingOfTheHandles(
        allowedLoads: Set[String],
        wrappers: String*
    ): Unit = {
      val through = calls.filter { name =>
        val owner = name.top.id
        owner.contains("VarHandle") || wrappers.exists(owner.startsWith)
      }
      assertEquals("calls through a handle" + context, Nil, through.toList)
      assertEquals(
        "dispatch" + context,
        Nil,
        ops.collect { case op: nir.Op.Method => op }.toList
      )
      assertEquals(
        "pointers allocated" + context,
        Nil,
        ops.collect {
          case op @ nir.Op.Box(ty, _) if nir.Type.isPtrBox(ty) => op
        }.toList
      )
      assertEquals(
        "handles loaded" + context,
        Nil,
        ops.collect {
          case op @ nir.Op.Fieldload(ty: nir.Type.Ref, _, name)
              if (ty.name.id.contains("$anon$") ||
                ty.name.id.contains("VarHandle")) &&
                !allowedLoads.contains(name.top.id) =>
            op
        }.toList
      )
    }

    def assertNotLoaded(module: String): Unit =
      assertFalse(
        s"load of $module" + context,
        ops.contains(nir.Op.Module(nir.Global.Top(module)))
      )
  }
}
