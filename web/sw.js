// Service worker do ChessLands (PWA instalavel).
// Estrategia: network-first pra shell do jogo (index.html/js/wasm/pck)
// — versao nova sempre entra, cache so segura o offline depois da
// primeira visita. Icones/manifest: cache-first.
// Cuidado com o wasm: o servidor manda index.wasm.gz com
// Content-Encoding gzip; o navegador entrega o corpo JA descomprimido
// pro fetch, entao ao guardar no cache removemos content-encoding/
// content-length, senao o cache serviria corpo puro com cabecalho
// gzip e o jogo nao abria offline.
// ecec3241f170 e carimbado pelo web-build/montar-web.py a cada build.
const CACHE = 'chesslands-ecec3241f170';
const SHELL = [
	'./',
	'index.html',
	'manifest.webmanifest',
	'icone-192.png',
	'icone-512.png',
	'icone-maskable-512.png',
	'apple-touch-icon.png',
];

self.addEventListener('install', (evento) => {
	evento.waitUntil(
		caches.open(CACHE)
			.then((cache) => cache.addAll(SHELL))
			.then(() => self.skipWaiting())
	);
});

self.addEventListener('activate', (evento) => {
	evento.waitUntil(
		caches.keys()
			.then((nomes) => Promise.all(
				nomes.filter((n) => n !== CACHE).map((n) => caches.delete(n))))
			.then(() => self.clients.claim())
	);
});

async function guardar(request, response) {
	// Clone sem cabecalhos de compressao/tamanho (ver nota do wasm).
	const headers = new Headers(response.headers);
	headers.delete('content-encoding');
	headers.delete('content-length');
	const limpa = new Response(await response.clone().arrayBuffer(), {
		status: response.status,
		statusText: response.statusText,
		headers,
	});
	const cache = await caches.open(CACHE);
	await cache.put(request, limpa);
}

self.addEventListener('fetch', (evento) => {
	const request = evento.request;
	if (request.method !== 'GET') return;
	const url = new URL(request.url);
	if (url.origin !== self.location.origin) return;
	// Helper de login do Firebase (proxy /__/auth/ na mesma
	// origem): nunca cachear nem interceptar, senao o retorno
	// do redirect do Google pode ser servido velho do cache.
	if (url.pathname.startsWith('/__/')) return;
	// Catalogo dinamico da loja: nunca cachear (preco/ativo tem
	// que ser o do servidor agora; offline o jogo usa o cache
	// local dele, nao um JSON velho do SW).
	if (url.pathname.startsWith('/loja-catalogo')) return;
	const ehIcone = /\.(png|webmanifest)$/.test(url.pathname);
	if (ehIcone) {
		// Cache-first: icone/manifest nao mudam dentro da versao.
		evento.respondWith(
			caches.match(request).then((cacheado) => cacheado || fetch(request).then((resp) => {
				if (resp.ok) guardar(request, resp);
				return resp;
			}))
		);
		return;
	}
	// Network-first pro resto (html/js/wasm/pck/worklets): online
	// sempre pega a versao atual; offline cai no cache da ultima visita.
	evento.respondWith(
		fetch(request).then((resp) => {
			if (resp.ok) guardar(request, resp);
			return resp;
		}).catch(() => caches.match(request, { ignoreSearch: true }))
	);
});
