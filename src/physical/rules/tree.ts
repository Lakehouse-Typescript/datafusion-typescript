/* A plan with notes on every operator, for rules that decide things while they walk. */
import type { ExecutionPlan } from '../plan.ts';

export class PlanNode<T> {
  plan: ExecutionPlan;
  data: T;
  children: PlanNode<T>[];
  constructor(plan: ExecutionPlan, data: T, children: PlanNode<T>[]) { this.plan = plan; this.data = data; this.children = children; }
  static of<T>(plan: ExecutionPlan, data: () => T): PlanNode<T> { return new PlanNode(plan, data(), plan.children.map((c) => PlanNode.of(c, data))); }
  /** Gives the plan the inputs that the children have now. */
  refresh(): this { this.plan = this.plan.rebuild(this.children.map((c) => c.plan)); return this; }
  up(f: (n: PlanNode<T>) => PlanNode<T>): PlanNode<T> { this.children = this.children.map((c) => c.up(f)); return f(this.refresh()); }
  down(f: (n: PlanNode<T>) => PlanNode<T>): PlanNode<T> { const n = f(this); n.children = n.children.map((c) => c.down(f)); return n.refresh(); }
}
