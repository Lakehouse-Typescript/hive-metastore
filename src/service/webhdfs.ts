import { request as httpRequest } from 'node:http';
import { request as httpsRequest } from 'node:https';
import { childLocation, splitLocation, type WarehouseFileIO } from './warehouse.js';

type HeaderInput = NonNullable<RequestInit['headers']>;

export interface WebHdfsOptions {
  root: string;
  endpoint: string;
  user?: string;
  delegationToken?: string | (() => Promise<string>);
  dataNodeOrigins?: string[];
  allowInsecureHttp?: boolean;
  timeoutMs?: number;
  headers?: HeaderInput | ((url: URL) => HeaderInput | Promise<HeaderInput>);
  fetch?: typeof globalThis.fetch;
}

function invalidLocation(): never {
  throw new Error('Location is outside the WebHDFS warehouse or is invalid');
}

function hdfsLocation(location: string): { scheme: string; authority: string; path: string } {
  const { scheme, authority, path } = splitLocation(location);
  if (!['hdfs', 'webhdfs', 'swebhdfs'].includes(scheme) || !authority || /[@\s?#]/.test(authority)) return invalidLocation();
  const parts = path.split('/').filter(Boolean);
  if (parts.some(part => part === '.' || part === '..' || /[\\\x00-\x1f\x7f]/.test(part))) {
    return invalidLocation();
  }
  return { scheme, authority: authority.toLowerCase(), path: '/' + parts.join('/') };
}

function origin(value: string, allowHttp: boolean): string {
  let url: URL;
  try { url = new URL(value); } catch { throw new Error('Invalid WebHDFS origin'); }
  if ((url.protocol !== 'https:' && !(allowHttp && url.protocol === 'http:')) ||
      url.username || url.password || url.pathname !== '/' || url.search || url.hash) {
    throw new Error('WebHDFS origins require HTTPS or explicit HTTP permission');
  }
  return url.origin;
}

function encodedPath(path: string): string {
  return path.split('/').map(encodeURIComponent).join('/');
}

function discard(response: Response): void {
  void response.body?.cancel().catch(() => undefined);
}

export class WebHdfsWarehouseFileIO implements WarehouseFileIO {
  private readonly root: ReturnType<typeof hdfsLocation>;
  private readonly endpoint: string;
  private readonly dataNodes: Set<string>;
  private readonly timeout: number;
  private readonly fetcher: typeof globalThis.fetch;

  constructor(private readonly options: WebHdfsOptions) {
    this.root = hdfsLocation(options.root);
    this.endpoint = origin(options.endpoint, options.allowInsecureHttp === true);
    this.dataNodes = new Set([this.endpoint, ...(options.dataNodeOrigins ?? [])
      .map(value => origin(value, options.allowInsecureHttp === true))]);
    this.timeout = options.timeoutMs ?? 30_000;
    if (!Number.isSafeInteger(this.timeout) || this.timeout < 1 || this.timeout > 2_147_483_647) {
      throw new Error('Invalid WebHDFS timeout');
    }
    if (options.user && options.delegationToken) throw new Error('Choose one WebHDFS identity');
    this.fetcher = options.fetch ?? globalThis.fetch;
  }

  private path(location: string, allowRoot: boolean): string {
    const value = hdfsLocation(location);
    if (value.scheme !== this.root.scheme || value.authority !== this.root.authority ||
        (value.path !== this.root.path && !value.path.startsWith(this.root.path === '/' ? '/' : this.root.path + '/')) ||
        (!allowRoot && value.path === this.root.path)) return invalidLocation();
    return value.path;
  }

  manages(location: string): boolean {
    try { this.path(location, true); return true; } catch { return false; }
  }

  exists(location: string): Promise<boolean> { return this.existsAt(this.path(location, true)); }

  private async url(path: string, operation: string, parameters: Record<string, string> = {}): Promise<URL> {
    const url = new URL(this.endpoint + '/webhdfs/v1' + encodedPath(path));
    url.searchParams.set('op', operation);
    for (const [key, value] of Object.entries(parameters)) url.searchParams.set(key, value);
    if (this.options.user) url.searchParams.set('user.name', this.options.user);
    const token = typeof this.options.delegationToken === 'function'
      ? await this.options.delegationToken() : this.options.delegationToken;
    if (token) url.searchParams.set('delegation', token);
    return url;
  }

  private async headers(url: URL): Promise<Headers> {
    const configured = typeof this.options.headers === 'function'
      ? await this.options.headers(url) : this.options.headers;
    return new Headers(configured);
  }

  private async request(url: URL, method: string, operation: string, body?: string): Promise<Response> {
    const headers = await this.headers(url);
    if (body !== undefined) headers.set('content-type', 'application/octet-stream');
    try {
      return await this.fetcher(url, {
        method, headers, redirect: 'manual', signal: AbortSignal.timeout(this.timeout),
        ...(body !== undefined ? { body } : {}),
      });
    } catch {
      throw new Error('WebHDFS ' + operation + ' request failed');
    }
  }

  private async writeFile(url: URL, contents: string): Promise<void> {
    if (this.options.fetch) {
      const response = await this.request(url, 'PUT', 'CREATE', contents);
      discard(response);
      if (response.status !== 201) throw new Error('WebHDFS CREATE returned HTTP ' + response.status);
      return;
    }
    const headers = await this.headers(url);
    headers.set('content-type', 'application/octet-stream');
    headers.set('content-length', String(Buffer.byteLength(contents)));
    headers.set('expect', '100-continue');
    const values: Record<string, string> = {};
    headers.forEach((value, name) => { values[name] = value; });
    const status = await new Promise<number>((resolve, reject) => {
      const request = (url.protocol === 'https:' ? httpsRequest : httpRequest)(url, {
        method: 'PUT', headers: values, signal: AbortSignal.timeout(this.timeout),
      }, response => {
        clearTimeout(fallback);
        response.resume();
        response.once('end', () => resolve(response.statusCode ?? 0));
        response.once('error', reject);
      });
      let sent = false;
      const send = (): void => {
        if (sent) return;
        sent = true;
        clearTimeout(fallback);
        request.end(contents);
      };
      const fallback = setTimeout(send, Math.min(1000, Math.max(1, Math.floor(this.timeout / 2)))).unref();
      request.once('continue', send);
      request.once('error', error => { clearTimeout(fallback); reject(error); });
      request.flushHeaders();
    }).catch(() => { throw new Error('WebHDFS CREATE request failed'); });
    if (status !== 201) throw new Error('WebHDFS CREATE returned HTTP ' + status);
  }

  private async json(response: Response, operation: string): Promise<Record<string, unknown>> {
    if (!response.ok) {
      discard(response);
      throw new Error('WebHDFS ' + operation + ' returned HTTP ' + response.status);
    }
    const reader = response.body?.getReader();
    if (!reader) throw new Error('WebHDFS ' + operation + ' returned an empty response');
    const decoder = new TextDecoder('utf-8', { ignoreBOM: true });
    let text = '';
    let length = 0;
    try {
      for (;;) {
        const chunk = await reader.read();
        if (chunk.done) break;
        length += chunk.value.length;
        if (length > 65536) throw new Error('WebHDFS response exceeds the configured limit');
        text += decoder.decode(chunk.value, { stream: true });
      }
    } catch (error) {
      void reader.cancel().catch(() => undefined);
      throw error;
    } finally {
      reader.releaseLock();
    }
    try {
      const value: unknown = JSON.parse(text + decoder.decode());
      if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error();
      return value as Record<string, unknown>;
    } catch { throw new Error('WebHDFS ' + operation + ' returned invalid JSON'); }
  }

  private async boolean(path: string, operation: string, method: string, parameters = {}): Promise<boolean> {
    const response = await this.request(await this.url(path, operation, parameters), method, operation);
    const value = await this.json(response, operation);
    if (typeof value.boolean !== 'boolean') throw new Error('WebHDFS ' + operation + ' returned an invalid result');
    return value.boolean;
  }

  private async existsAt(path: string): Promise<boolean> {
    const response = await this.request(await this.url(path, 'GETFILESTATUS'), 'GET', 'GETFILESTATUS');
    if (response.status === 404) { discard(response); return false; }
    const value = await this.json(response, 'GETFILESTATUS');
    if (!value.FileStatus) throw new Error('WebHDFS GETFILESTATUS returned an invalid result');
    return true;
  }

  async mkdir(location: string): Promise<void> {
    if (!await this.boolean(this.path(location, true), 'MKDIRS', 'PUT')) throw new Error('WebHDFS MKDIRS failed');
  }

  async delete(location: string): Promise<void> {
    const path = this.path(location, false);
    if (!await this.boolean(path, 'DELETE', 'DELETE', { recursive: 'true' }) && await this.existsAt(path)) {
      throw new Error('WebHDFS DELETE failed');
    }
  }

  async move(source: string, destination: string): Promise<void> {
    const from = this.path(source, false), to = this.path(destination, false);
    if (from === to) return;
    const sourceExists = await this.existsAt(from), destinationExists = await this.existsAt(to);
    if (!sourceExists && destinationExists) return;
    if (!sourceExists || destinationExists) throw new Error('WebHDFS RENAME source or destination is invalid');
    const parent = to.slice(0, to.lastIndexOf('/')) || '/';
    if (!await this.boolean(parent, 'MKDIRS', 'PUT')) throw new Error('WebHDFS MKDIRS failed');
    if (!await this.boolean(from, 'RENAME', 'PUT', { destination: to }) &&
        (await this.existsAt(from) || !await this.existsAt(to))) throw new Error('WebHDFS RENAME failed');
  }

  async truncateAcid(location: string, writeId: bigint): Promise<void> {
    if (writeId < 1n) throw new Error('An ACID write id is required');
    const base = childLocation(location, 'base_' + writeId.toString().padStart(7, '0'));
    await this.mkdir(base);
    const path = this.path(childLocation(base, '_metadata_acid'), false);
    const response = await this.request(await this.url(path, 'CREATE', { overwrite: 'true' }), 'PUT', 'CREATE');
    const redirect = response.headers.get('location');
    discard(response);
    if (response.status !== 307 || !redirect) throw new Error('WebHDFS CREATE returned an invalid redirect');
    let target: URL;
    try { target = new URL(redirect, this.endpoint); } catch { throw new Error('Invalid WebHDFS redirect'); }
    let targetPath: string;
    try { targetPath = decodeURIComponent(target.pathname); } catch { throw new Error('Invalid WebHDFS redirect'); }
    if (target.username || target.password || target.hash || !this.dataNodes.has(target.origin) ||
        targetPath !== '/webhdfs/v1' + path || target.searchParams.get('op')?.toUpperCase() !== 'CREATE') {
      throw new Error('WebHDFS CREATE redirect is outside the configured data nodes');
    }
    await this.writeFile(target, '{"thisFileVersion":"0","dataFormat":"truncated"}');
  }
}
