import { fail, MetastoreError, object, register, type Registry, text } from './common.js';

/** Integrates a deployment's token authority with authenticated metastore connections. */
export interface DelegationTokenProvider {
  issue(owner: string, renewer: string, principal: string): Promise<string>;
  renew(token: string, principal: string): Promise<bigint>;
  cancel(token: string, principal: string): Promise<void>;
}

export function registerAdministration(registry: Registry): void {
  register(registry, ['getCpuProfile'], false, () => '');
  for (const method of ['get_delegation_token', 'renew_delegation_token', 'cancel_delegation_token', 'cm_recycle']) {
    registry.set(method, {
      write: false,
      handle: () => fail('MetaException', 'External operation is unavailable'),
      external: async (settings, args, principal) => {
        if (method === 'cm_recycle') {
          if (!settings.fileIO.recycle) fail('MetaException', 'A change management file adapter is required');
          const request = object(args[0]);
          await settings.fileIO.recycle(text(request.dataPath), request.purge === true);
          return {};
        }
        if (!principal || !settings.delegationTokens) {
          fail('MetaException', 'An authenticated token authority is required');
        }
        try {
          if (method === 'get_delegation_token') {
            return await settings.delegationTokens.issue(text(args[0]), text(args[1]), principal);
          }
          if (method === 'renew_delegation_token') return await settings.delegationTokens.renew(text(args[0]), principal);
          await settings.delegationTokens.cancel(text(args[0]), principal);
          return undefined;
        } catch (error) {
          if (error instanceof MetastoreError) throw error;
          return fail('MetaException', 'Delegation token request failed');
        }
      },
    });
  }
}
