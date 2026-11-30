// format: off

package scala.scalanative.runtime;

import scala.scalanative.runtime.NativeVarHandle.FieldBinding;

/** JVM-only symbols for calls emitted by the compiler plugin.
 *
 * nativelib is compiled before javalib, where the Scala object with the real
 * implementation lives. The plugin's JVM tests only see nativelib. These
 * factories let those tests type the generated call; Native links it to the
 * Scala object instead. Access modes dispatch through NativeVarHandle.
 * Return the JDK-independent protocol so these symbols can be loaded against
 * the Java 8 API without resolving the JDK VarHandle class.
 */
public final class VarHandle {
  private VarHandle() {}

  /** The classes that the Scala 3 lowering of a lookup extends, one for each kind of variable. Like the factories,
   * they stand for the classes of the same names in the Scala object of javalib, and declare the members that the
   * generated subclass implements.
   */
  public static abstract class Handle {
    public abstract RawPtr fieldAddress(Object receiver);
    public abstract Class<?> coordinateType();
  }
  public static abstract class BooleanHandle extends Handle {}
  public static abstract class ByteHandle extends Handle {}
  public static abstract class ShortHandle extends Handle {}
  public static abstract class CharHandle extends Handle {}
  public static abstract class IntHandle extends Handle {}
  public static abstract class LongHandle extends Handle {}
  public static abstract class FloatHandle extends Handle {}
  public static abstract class DoubleHandle extends Handle {}
  public static abstract class ReferenceHandle extends Handle {
    protected abstract Class<?> variableType();
  }

  public static NativeVarHandle createBooleanHandle(FieldBinding binding, Class<?> coordinateType) { throw new AssertionError("stub"); }
  public static NativeVarHandle createByteHandle(FieldBinding binding, Class<?> coordinateType) { throw new AssertionError("stub"); }
  public static NativeVarHandle createShortHandle(FieldBinding binding, Class<?> coordinateType) { throw new AssertionError("stub"); }
  public static NativeVarHandle createCharHandle(FieldBinding binding, Class<?> coordinateType) { throw new AssertionError("stub"); }
  public static NativeVarHandle createIntHandle(FieldBinding binding, Class<?> coordinateType) { throw new AssertionError("stub"); }
  public static NativeVarHandle createLongHandle(FieldBinding binding, Class<?> coordinateType) { throw new AssertionError("stub"); }
  public static NativeVarHandle createFloatHandle(FieldBinding binding, Class<?> coordinateType) { throw new AssertionError("stub"); }
  public static NativeVarHandle createDoubleHandle(FieldBinding binding, Class<?> coordinateType) { throw new AssertionError("stub"); }
  public static NativeVarHandle createReferenceHandle(FieldBinding binding, Class<?> coordinateType, Class<?> variableType) { throw new AssertionError("stub"); }
}
