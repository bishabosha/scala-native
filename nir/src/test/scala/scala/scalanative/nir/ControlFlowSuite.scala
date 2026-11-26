package scala.scalanative.nir

import org.junit.Assert._
import org.junit.Test

class ControlFlowSuite {
  private implicit val pos: SourcePosition = SourcePosition.NoPosition
  private implicit val scope: ScopeId = ScopeId.TopLevel

  private def local(id: Int, ty: Type = Type.Int) = Val.Local(Local(id), ty)
  private def label(id: Int, params: Val.Local*) = Inst.Label(Local(id), params)
  private def jump(id: Int, args: Val*) = Inst.Jump(Next.Label(Local(id), args))
  private def labels(insts: Seq[Inst]) = insts.collect {
    case Inst.Label(id, _) => id.id
  }

  @Test def appendsABlockToItsOnlyPredecessor(): Unit = {
    val x = local(10)
    val sum =
      Inst.Let(Local(11), Op.Bin(Bin.Iadd, Type.Int, x, Val.Int(1)), Next.None)
    val merged = ControlFlow.mergeLinearBlocks(
      Seq(
        label(0),
        jump(1),
        label(1),
        jump(2, Val.Int(41)),
        label(2, x),
        sum,
        Inst.Ret(local(11))
      )
    )
    assertEquals(Seq(0L), labels(merged))
    // The parameter of the appended block becomes a copy of its argument.
    assertEquals(
      Seq(
        label(0),
        Inst.Let(Local(10), Op.Copy(Val.Int(41)), Next.None),
        sum,
        Inst.Ret(local(11))
      ),
      merged
    )
  }

  @Test def keepsBlocksThatHaveSeveralPredecessors(): Unit = {
    val i = local(10)
    val next =
      Inst.Let(Local(11), Op.Bin(Bin.Iadd, Type.Int, i, Val.Int(1)), Next.None)
    val done = Inst.Let(
      Local(12),
      Op.Comp(Comp.Ieq, Type.Int, local(11), Val.Int(8)),
      Next.None
    )
    val insts = Seq(
      label(0),
      jump(1),
      // preheader, only reached from the entry
      label(1),
      jump(2, Val.Int(0)),
      // loop header, reached from the preheader and from itself
      label(2, i),
      next,
      done,
      Inst.If(
        local(12, Type.Bool),
        Next(Local(3)),
        Next.Label(Local(2), Seq(local(11)))
      ),
      label(3),
      jump(4),
      label(4),
      Inst.Ret(local(11)),
      // unreachable
      label(5),
      Inst.Ret(Val.Int(0))
    )
    val merged = ControlFlow.mergeLinearBlocks(insts)
    assertEquals(Seq(0L, 2L, 3L), labels(merged))
    assertEquals(
      Seq(
        label(0),
        jump(2, Val.Int(0)),
        label(2, i),
        next,
        done,
        Inst.If(
          local(12, Type.Bool),
          Next(Local(3)),
          Next.Label(Local(2), Seq(local(11)))
        ),
        label(3),
        Inst.Ret(local(11))
      ),
      merged
    )
  }

  @Test def keepsExceptionHandlers(): Unit = {
    val exc = local(20, Rt.Object)
    val call = Inst.Let(
      Local(11),
      Op.Call(
        Type.Function(Seq.empty, Type.Int),
        Val.Global(Global.Top("f"), Type.Ptr),
        Seq.empty
      ),
      Next.Unwind(exc, Next(Local(2)))
    )
    val insts = Seq(
      label(0),
      call,
      jump(1),
      label(1),
      Inst.Ret(local(11)),
      // entered by unwinding only, with the exception as its parameter
      label(2, exc),
      jump(3),
      label(3),
      Inst.Ret(Val.Int(0))
    )
    val merged = ControlFlow.mergeLinearBlocks(insts)
    assertEquals(Seq(0L, 2L), labels(merged))
    assertEquals(
      Seq(
        label(0),
        call,
        Inst.Ret(local(11)),
        label(2, exc),
        Inst.Ret(Val.Int(0))
      ),
      merged
    )
  }
}
