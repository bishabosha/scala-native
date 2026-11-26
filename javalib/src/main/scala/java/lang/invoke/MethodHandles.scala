package java.lang.invoke

import scala.scalanative.annotation.stub

// scalafmt: { maxColumn = 120}

/** Compile-time marker for field VarHandle lookup.
 *
 *  Scala Native deliberately does not provide reflective lookup at runtime. The compiler plugin recognises literal
 *  findVarHandle/findStaticVarHandle calls and either lowers them to a direct field operation or reports a compile-time
 *  error.
 *
 *  With Scala 3, a handle kept in a `val` (of an object, of a class, `@static` or local) is known to the optimizer, as
 *  a `static final` one is to the JVM: in release modes an access through it is compiled to the atomic operation on the
 *  field, also when the handle is passed to a method that is inlined. A handle kept anywhere else (a `var`, a lazy val,
 *  a collection) is dispatched on at each access. Such a `val` is assumed to hold its handle: an access through it that
 *  runs before the `val` is initialized operates on the field instead of throwing a NullPointerException.
 */
object MethodHandles {
  @stub() def lookup(): Lookup = ???
  @stub() def privateLookupIn(targetClass: Class[_], caller: Lookup): Lookup = ???

  final class Lookup private[invoke] () {
    @stub() def findVarHandle(refc: Class[_], name: String, `type`: Class[_]): VarHandle = ???
    @stub() def findStaticVarHandle(refc: Class[_], name: String, `type`: Class[_]): VarHandle = ???
  }
}
