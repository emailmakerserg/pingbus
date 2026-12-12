// frame/action-spec.js — typed action contracts, input validation, authorization, and HTTP route generation
function checkInput(schema, raw) {
  if (raw === null || typeof raw !== 'object' || Array.isArray(raw)) return { ok: false, errors: ['expected an object'] };
  const errors = [], value = {};
  for (const key of Object.keys(raw)) if (!Object.hasOwn(schema, key)) errors.push(`${key}: unexpected field`);
  for (const [key, rule] of Object.entries(schema)) {
    const v = raw[key];
    if (v === undefined || v === null || v === '') { if (rule.required) errors.push(`${key}: required field`); continue; }
    if (rule.type === 'number') {                           // numbers may arrive as JSON numbers or query-string text
      const number = typeof v === 'number' ? v : Number(v);
      if (!Number.isFinite(number)) { errors.push(`${key}: expected a number`); continue; }
      if (rule.integer && !Number.isInteger(number)) { errors.push(`${key}: expected an integer`); continue; }
      if (rule.min !== undefined && number < rule.min) { errors.push(`${key}: must be at least ${rule.min}`); continue; }
      if (rule.max !== undefined && number > rule.max) { errors.push(`${key}: must be at most ${rule.max}`); continue; }
      value[key] = number;
      continue;
    }
    if (typeof v !== 'string') { errors.push(`${key}: expected a string`); continue; }
    const text = v.trim();
    if (rule.required && text === '') { errors.push(`${key}: required field`); continue; }
    if (rule.maxLength && text.length > rule.maxLength) errors.push(`${key}: exceeds ${rule.maxLength} characters`);
    if (rule.oneOf && !rule.oneOf.includes(text)) errors.push(`${key}: must be one of: ${rule.oneOf.join(', ')}`);
    value[key] = text;
  }
  return errors.length ? { ok: false, errors } : { ok: true, value: Object.freeze(value) };
}

class ActionSpec {
  constructor({ name, kind = 'command', title = name, input = {}, output, permission, internal = false, run }) {   // kind: 'command' | 'query'
    if (!/^[A-Z][A-Za-z0-9]*\.[a-z][A-Za-z0-9]*$/.test(name)) throw new Error(`ActionSpec: name "${name}" must match Domain.verb`);
    if (!Array.isArray(output) || !output.length) throw new Error(`ActionSpec ${name}: output receipts must be declared`);
    if (!permission) throw new Error(`ActionSpec ${name}: permission must be declared`);
    Object.freeze(Object.assign(this, { name, kind, title, input, output, permission, internal: Boolean(internal), run }));
  }
  describe() { const { name, kind, title, input, output, permission } = this; return { name, kind, title, input, output, permission }; }
  async call(raw, ctx) {                                    // executable action wrapper returning a uniform envelope
    if (!ctx?.actor?.rights.includes(this.permission)) return { ok: false, code: 'forbidden', detail: { permission: this.permission } };
    const checked = checkInput(this.input, raw);
    if (!checked.ok) return { ok: false, code: 'bad_input', detail: { errors: checked.errors } };
    try {
      const receipt = await this.run(checked.value, ctx);
      if (!receipt || !this.output.includes(receipt.kind)) throw new Error(`action ${this.name}: undeclared receipt ${receipt?.kind}`);
      if (receipt.kind === 'Denied') return { ok: false, code: 'denied', detail: { reason: receipt.reason } };
      return { ok: true, receipt };
    } catch (error) {
      return { ok: false, code: 'crashed', detail: { message: error.message } };
    }
  }
}

const denied = reason => ({ kind: 'Denied', reason });

function routesFrom(specs) {                                // 'Topics.create' -> POST /api/topics/create; internal actions stay off HTTP
  return specs.filter(spec => !spec.internal).map(spec => {
    const [territory, verb] = spec.name.split('.');
    return { method: spec.kind === 'query' ? 'GET' : 'POST', path: `/api/${territory.toLowerCase()}/${verb}`,
             passport: spec.describe(), call: (raw, ctx) => spec.call(raw, ctx) };
  });
}

module.exports = { checkInput, ActionSpec, denied, routesFrom };
