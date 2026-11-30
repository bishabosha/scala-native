package scala.scalanative
package interflow

import java.util.Arrays

import scalanative.codegen.Lower
import scalanative.linker._

private[interflow] trait Intrinsics { self: Interflow =>

  val arrayApplyIntrinsics = Lower.arrayApply.values.toSet[nir.Global]
  val arrayUpdateIntrinsics = Lower.arrayUpdate.values.toSet[nir.Global]
  val arrayLengthIntrinsic = Lower.arrayLength
  val arrayIntrinsics =
    arrayApplyIntrinsics ++ arrayUpdateIntrinsics + arrayLengthIntrinsic

  private val boxIntrinsicType = Lower.BoxTo.collect {
    case (tpe, nir.Global.Member(nir.Global.Top(className), method)) =>
      val nir.Sig.Method(methodName, _, _) = method.unmangled: @unchecked
      ((className, methodName), tpe)
  }
  private val unboxIntrinsicType = Lower.UnboxTo.collect {
    case (tpe, nir.Global.Member(nir.Global.Top(className), method)) =>
      val nir.Sig.Method(methodName, _, _) = method.unmangled: @unchecked
      ((className, methodName), tpe)
  }

  private val Object = nir.Global.Top("java.lang.Object")
  private val Class = nir.Global.Top("java.lang.Class")
  private val Integer = nir.Global.Top("java.lang.Integer$")
  private val Math = nir.Global.Top("java.lang.Math$")

  def intrinsic(
      ty: nir.Type.Function,
      name: nir.Global.Member,
      rawArgs: Seq[nir.Val]
  )(implicit
      state: State,
      srcPosition: nir.SourcePosition,
      scopeId: nir.ScopeId
  ): Option[nir.Val] = {
    def emit(args: Seq[nir.Val]) =
      state.emit(
        nir.Op.Call(
          ty,
          nir.Val.Global(name, nir.Type.Ptr),
          args.map(state.materialize(_))
        )
      )

    name match {
      // The body of getClass loads the class without checking for null, so
      // a receiver that may be null goes through a lookup, which checks it
      case nir.Global.Member(Object, nir.Rt.GetClassSig) =>
        val args = rawArgs.map(eval)
        args match {
          case Seq(VirtualRef(_, cls, _)) =>
            Some(nir.Val.Global(cls.name, nir.Rt.Class))
          case Seq(value) =>
            val objty = value match {
              case InstanceRef(ty) => ty
              case _               => value.ty
            }
            objty match {
              case refty: nir.Type.RefKind if refty.isNullable =>
                val obj = state.materialize(value)
                val meth = state.emit(nir.Op.Method(obj, nir.Rt.GetClassSig))
                Some(state.emit(nir.Op.Call(ty, meth, Seq(obj))))
              case refty: nir.Type.RefKind if refty.isExact =>
                Some(nir.Val.Global(refty.className, nir.Rt.Class))
              case _ =>
                None
            }
          case _ =>
            Some(emit(args))
        }
      case nir.Global.Member(Class, nir.Rt.IsArraySig) =>
        val args = rawArgs.map(eval)
        args match {
          case Seq(nir.Val.Global(clsName: nir.Global.Top, ty))
              if ty == nir.Rt.Class =>
            Some(nir.Val.Bool(nir.Type.isArray(clsName)))
          case _ =>
            None
        }
      case nir.Global.Member(Class, nir.Rt.IsAssignableFromSig) =>
        val args = rawArgs.map(eval)
        // A class constant is either the global of the class or a literal
        def constant(value: nir.Val): Option[ScopeInfo] = value match {
          case nir.Val.Global(ScopeRef(info), ty) if ty == nir.Rt.Class =>
            Some(info)
          case nir.Val.ClassOf(ScopeRef(info)) => Some(info)
          case _                               => None
        }
        val folded = args match {
          case Seq(l, r) =>
            for (linfo <- constant(l); rinfo <- constant(r))
              yield nir.Val.Bool(rinfo.is(linfo))
          case _ =>
            None
        }
        // Keep the call when the classes are not known here: once its body
        // is inlined, a caller that this code is inlined into in turn, and
        // that passes it constants, has nothing left to fold.
        folded.orElse(Some(emit(args)))
      case nir.Global.Member(Class, nir.Rt.GetNameSig) =>
        val args = rawArgs.map(eval)
        args match {
          case Seq(nir.Val.Global(name: nir.Global.Top, ty))
              if ty == nir.Rt.Class =>
            Some(eval(nir.Val.String(name.id)))
          case _ =>
            None
        }
      case nir.Global.Member(Integer, nir.Rt.BitCountSig) =>
        val args = rawArgs.map(eval)
        args match {
          case Seq(_, nir.Val.Int(v)) =>
            Some(nir.Val.Int(java.lang.Integer.bitCount(v)))
          case _ =>
            None
        }
      case nir.Global.Member(Integer, nir.Rt.ReverseBytesSig) =>
        val args = rawArgs.map(eval)
        args match {
          case Seq(_, nir.Val.Int(v)) =>
            Some(nir.Val.Int(java.lang.Integer.reverseBytes(v)))
          case _ =>
            None
        }
      case nir.Global.Member(Integer, nir.Rt.NumberOfLeadingZerosSig) =>
        val args = rawArgs.map(eval)
        args match {
          case Seq(_, nir.Val.Int(v)) =>
            Some(nir.Val.Int(java.lang.Integer.numberOfLeadingZeros(v)))
          case _ =>
            None
        }
      case nir.Global.Member(Math, nir.Rt.CosSig) =>
        val args = rawArgs.map(eval)
        args match {
          case Seq(_, nir.Val.Double(v)) =>
            Some(nir.Val.Double(java.lang.Math.cos(v)))
          case _ =>
            None
        }
      case nir.Global.Member(Math, nir.Rt.SinSig) =>
        val args = rawArgs.map(eval)
        args match {
          case Seq(_, nir.Val.Double(v)) =>
            Some(nir.Val.Double(java.lang.Math.sin(v)))
          case _ =>
            None
        }
      case nir.Global.Member(Math, nir.Rt.PowSig) =>
        val args = rawArgs.map(eval)
        args match {
          case Seq(_, nir.Val.Double(v1), nir.Val.Double(v2)) =>
            Some(nir.Val.Double(java.lang.Math.pow(v1, v2)))
          case _ =>
            None
        }
      case nir.Global.Member(Math, nir.Rt.SqrtSig) =>
        val args = rawArgs.map(eval)
        args match {
          case Seq(_, nir.Val.Double(v)) =>
            Some(nir.Val.Double(java.lang.Math.sqrt(v)))
          case _ =>
            None
        }
      case nir.Global.Member(Math, nir.Rt.MaxSig) =>
        val args = rawArgs.map(eval)
        args match {
          case Seq(_, nir.Val.Double(v1), nir.Val.Double(v2)) =>
            Some(nir.Val.Double(java.lang.Math.max(v1, v2)))
          case _ =>
            None
        }
      case _ if arrayApplyIntrinsics.contains(name) =>
        val Seq(arr, idx) = rawArgs
        val nir.Type.Function(_, elemty) = ty
        Some(eval(nir.Op.Arrayload(elemty, arr, idx)))
      case _ if arrayUpdateIntrinsics.contains(name) =>
        val Seq(arr, idx, value) = rawArgs
        val nir.Type.Function(Seq(_, _, elemty), _) = ty: @unchecked
        Some(eval(nir.Op.Arraystore(elemty, arr, idx, value)))
      case _ if name == arrayLengthIntrinsic =>
        val Seq(arr) = rawArgs
        Some(eval(nir.Op.Arraylength(arr)))
      case nir.Global.Member(nir.Rt.Runtime.name, nir.Rt.FromRawPtrSig) =>
        val Seq(_, value) = rawArgs
        Some(eval(nir.Op.Box(nir.Rt.BoxedPtr, value)))
      case nir.Global.Member(nir.Rt.Runtime.name, nir.Rt.ToRawPtrSig) =>
        val Seq(_, value) = rawArgs
        Some(eval(nir.Op.Unbox(nir.Rt.BoxedPtr, value)))
      // The C functions for a load and a store of an atomic are the
      // instructions themselves: emitting those saves the call, which nothing
      // inlines unless the program is linked with LTO. The functions that
      // take the memory order are replaced when the order is known: it is
      // itself the result of a C function, whose call is delayed so that it
      // can be recognized here and is dropped when nothing else uses it.
      // Not in a program without multithreading: there the instructions are
      // compiled to plain loads and stores, which do not do for what C code,
      // a signal handler or a thread not made by the Java library shares.
      case nir.Global.Member(_, sig)
          if sig.isExtern && config.compilerConfig.multithreadingSupport =>
        val nir.Sig.Extern(id) = sig.unmangled: @unchecked
        val memoryOrderPrefix = "scalanative_atomic_memory_order_"
        def withoutOrder(operation: String) =
          id.startsWith("scalanative_atomic_" + operation + "_") &&
            !id.contains("_explicit_")
        def withOrder(operation: String) =
          id.startsWith("scalanative_atomic_" + operation + "_explicit_")
        def orderOf(order: nir.Val): Option[String] = {
          // The call that makes the order, also after it was emitted for
          // another use of the same order.
          val virtual = order match {
            case nir.Val.Local(local, _) if local.id >= 0 =>
              state.loadLocal(local)
            case _ => order
          }
          val call = virtual match {
            case _: nir.Val.Virtual =>
              state.delayed.collectFirst {
                case (call: nir.Op.Call, `virtual`) => call
              }
            case _ => None
          }
          call
            .collect {
              case nir.Op.Call(
                    _,
                    nir.Val.Global(nir.Global.Member(_, orderSig), _),
                    Seq()
                  ) if orderSig.isExtern =>
                val nir.Sig.Extern(orderId) = orderSig.unmangled: @unchecked
                orderId
            }
            .collect {
              case orderId if orderId.startsWith(memoryOrderPrefix) =>
                orderId.stripPrefix(memoryOrderPrefix)
            }
        }
        def loadOrder(order: nir.Val) = orderOf(order).collect {
          case "relaxed"             => nir.MemoryOrder.Monotonic
          case "consume" | "acquire" => nir.MemoryOrder.Acquire
          case "seq_cst"             => nir.MemoryOrder.SeqCst
        }
        def storeOrder(order: nir.Val) = orderOf(order).collect {
          case "relaxed" => nir.MemoryOrder.Monotonic
          case "release" => nir.MemoryOrder.Release
          case "seq_cst" => nir.MemoryOrder.SeqCst
        }
        def load(valty: nir.Type, ptr: nir.Val, order: nir.MemoryOrder) = {
          val address = state.materialize(eval(ptr))
          Some(state.emit(nir.Op.Load(valty, address, Some(order))))
        }
        def store(
            valty: nir.Type,
            ptr: nir.Val,
            value: nir.Val,
            order: nir.MemoryOrder
        ) = {
          val address = state.materialize(eval(ptr))
          val stored = state.materialize(eval(value))
          state.emit(nir.Op.Store(valty, address, stored, Some(order)))
          Some(nir.Val.Unit)
        }
        (ty, rawArgs) match {
          case (nir.Type.Function(Seq(), nir.Type.Int), Seq())
              if id.startsWith(memoryOrderPrefix) =>
            Some(
              state.delay(
                nir.Op.Call(ty, nir.Val.Global(name, nir.Type.Ptr), Seq.empty)
              )
            )
          case (nir.Type.Function(Seq(_), valty), Seq(ptr))
              if valty != nir.Type.Unit && withoutOrder("load") =>
            load(valty, ptr, nir.MemoryOrder.SeqCst)
          case (nir.Type.Function(Seq(_, valty), _), Seq(ptr, value))
              if withoutOrder("store") =>
            store(valty, ptr, value, nir.MemoryOrder.SeqCst)
          case (nir.Type.Function(Seq(_, _), valty), Seq(ptr, order))
              if valty != nir.Type.Unit && withOrder("load") =>
            loadOrder(order).flatMap(load(valty, ptr, _))
          case (
                nir.Type.Function(Seq(_, valty, _), _),
                Seq(ptr, value, order)
              ) if withOrder("store") =>
            storeOrder(order).flatMap(store(valty, ptr, value, _))
          case _ => None
        }
      case nir.Global.Member(nir.Global.Top(className), method) =>
        method.unmangled match {
          case nir.Sig.Method(methodName, _, _) =>
            // Lower.BoxTo and Lower.UnboxTo maps use the companion object name,
            // but java static methods on the class are also present
            // and we need to handle them.
            val isCompanionObject = className.last == '$'
            val companionObjectName = if (isCompanionObject) {
              className
            } else {
              className + '$'
            }

            boxIntrinsicType
              .get((companionObjectName, methodName))
              .map(tpe => eval(nir.Op.Box(tpe, rawArgs.last)))
              .orElse(
                unboxIntrinsicType
                  .get((companionObjectName, methodName))
                  .map(tpe => eval(nir.Op.Unbox(tpe, rawArgs.last)))
              )
          case _ => None
        }
    }
  }
}
