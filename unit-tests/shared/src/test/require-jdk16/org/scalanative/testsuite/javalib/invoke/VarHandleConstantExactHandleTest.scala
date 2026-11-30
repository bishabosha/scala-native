package org.scalanative.testsuite.javalib.invoke

import java.lang.invoke.{MethodHandles, VarHandle, WrongMethodTypeException}

import org.junit.Assert._
import org.junit.Test

import org.scalanative.testsuite.utils.AssertThrows.assertThrows

/** A handle with exact behavior kept in a val: it is told the types that an
 *  access is written with, whatever the compiler knows of the values.
 */
class VarHandleConstantExactHandleTest {
  import VarHandleConstantExactHandleTest._

  @Test def receiverWrittenAsAnAnyRefIsRefused(): Unit = {
    val cell = new Cell
    val previous: Int = Cell.EXACT.getAndAdd(cell, 1)
    assertEquals(0, previous)
    assertThrows(
      classOf[WrongMethodTypeException], {
        val read: Int = Cell.EXACT.getAndAdd(cell: AnyRef, 1)
        read
      }
    )
    assertEquals(1, cell.current)
  }
}

object VarHandleConstantExactHandleTest {
  final class Cell {
    @volatile private var value: Int = 0
    def current: Int = value
  }
  object Cell {
    val EXACT: VarHandle = MethodHandles
      .privateLookupIn(classOf[Cell], MethodHandles.lookup())
      .findVarHandle(classOf[Cell], "value", classOf[Int])
      .withInvokeExactBehavior()
  }
}
