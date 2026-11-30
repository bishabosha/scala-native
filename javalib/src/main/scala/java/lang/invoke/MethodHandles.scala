package java.lang.invoke

import scala.scalanative.annotation.stub

// scalafmt: { maxColumn = 120}

/** Compile-time marker for field VarHandle lookup.
 *
 *  Scala Native deliberately does not provide reflective lookup at runtime. The compiler plugin recognises literal
 *  findVarHandle/findStaticVarHandle calls and either lowers them to a direct field operation or reports a compile-time
 *  error.
 *
 *  With Scala 3, the optimizer knows the handle that a `val` is initialized with, as the JVM does for a `static final`
 *  one, when nothing can read the `val` before it is assigned: the `val` of an object, a `@static val`, or the `val` of
 *  a class marked `@safePublish`, whose initializer runs no other code before the assignment. A local `val` is known as
 *  well. In release modes an access through such a handle is compiled to the atomic operation on the field, also when
 *  the handle is passed to a method that is inlined. Any other handle (in a `var`, a lazy val, a collection, or a `val`
 *  assigned after its object has called other code) is dispatched on at each access.
 */
object MethodHandles {
  @stub() def lookup(): Lookup = ???
  @stub() def privateLookupIn(targetClass: Class[_], caller: Lookup): Lookup = ???

  final class Lookup private[invoke] () {
    @stub() def findVarHandle(refc: Class[_], name: String, `type`: Class[_]): VarHandle = ???
    @stub() def findStaticVarHandle(refc: Class[_], name: String, `type`: Class[_]): VarHandle = ???
  }
}
