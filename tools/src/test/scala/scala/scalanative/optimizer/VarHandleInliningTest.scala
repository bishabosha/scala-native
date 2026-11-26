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

  /** A handle in a val of an instance, and in a local val. The instance is
   *  loaded from wherever it is kept, and its field may be read, but the access
   *  does not depend on what is read.
   */
  @Test def instanceAndLocalVals(): Unit =
    check(
      build.Mode.releaseFast,
      s"""|$counter
          |final class Owner {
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
        "store_explicit_int",
        "load_explicit_int",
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
   *  initialized: it is still loaded for that, but only for that.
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
          |  Registry.register()
          |  val COUNT: VarHandle = ${lookup("count", "Int")}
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
      setupConfig = _.withMode(mode)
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
    def assertAtomicCalls(expected: String*): Unit = {
      val prefix = "scalanative_atomic_"
      def suffix(ty: nir.Type) = ty match {
        case nir.Type.Bool       => "bool"
        case nir.Type.Int        => "int"
        case nir.Type.Long       => "llong"
        case _: nir.Type.RefKind => "intptr"
        case other               => other.show
      }
      def function(name: nir.Global.Member): Option[String] =
        if (!name.sig.isExtern) None
        else
          name.sig.unmangled match {
            case nir.Sig.Extern(id)
                if id.startsWith(prefix) && !id.contains("memory_order") =>
              Some(id.stripPrefix(prefix))
            case _ => None
          }
      val seqCst = Some(nir.MemoryOrder.SeqCst)
      val atomic = ops.flatMap {
        case nir.Op.Call(_, nir.Val.Global(name: nir.Global.Member, _), _) =>
          function(name)
        case nir.Op.Load(ty, _, `seqCst`)     => Some("load_" + suffix(ty))
        case nir.Op.Store(ty, _, _, `seqCst`) => Some("store_" + suffix(ty))
        case _                                => None
      }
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
