// Service worker do ChessLands (PWA instalável).
// Estratégia (2026-12-18, entrada de 25-30s): o shell do jogo
// (index.html/js/wasm/pck/worklets/ícones) é CACHE-FIRST dentro da
// versão. Antes era network-first e, como o servidor manda
// Cache-Control: no-cache sem ETag/Last-Modified, TODA visita
// rebaixava wasm.gz (9,5 MB) + pck (4,7 MB) inteiros — era isso
// que levava 25-30s até o menu em rede móvel.
// Versão nova continua entrando: ce08e92bd816 é o hash de conteúdo
// do build (montar-web.py); build novo = sw.js diferente = o
// navegador instala o SW novo, que precacheia o shell pequeno,
// apaga o cache velho no activate e baixa wasm/pck novos na
// primeira visita da versão. Na visita da troca o jogador pode
// abrir a versão anterior inteira (consistente) e a nova na
// seguinte — nunca metade de cada.
// Cuidado com o wasm: o servidor manda index.wasm.gz com
// Content-Encoding gzip; o navegador entrega o corpo JÁ
// descomprimido pro fetch, então ao guardar no cache removemos
// content-encoding/content-length, senão o cache serviria corpo
// puro com cabeçalho gzip e o jogo não abria offline.
// ce08e92bd816 é carimbado pelo web-build/montar-web.py a cada build.
const CACHE = 'chesslands-ce08e92bd816';
// Precache só do shell pequeno: wasm/pck entram no cache pelo
// fetch do próprio engine (precachear aqui baixaria 14 MB em
// paralelo com o engine na primeira visita, dobrando a espera).
const SHELL = [
	'./',
	'index.html',
	'manifest.webmanifest',
	'icone-192.png',
	'icone-512.png',
	'icone-maskable-512.png',
	'apple-touch-icon.png',
];
const ARQUIVOS_SHELL = new Set([
	'/', '/index.html', '/index.js', '/index.wasm', '/index.pck',
	'/index.png', '/index.icon.png', '/index.apple-touch-icon.png',
	'/index.audio.worklet.js', '/index.audio.position.worklet.js',
	'/manifest.webmanifest', '/icone-192.png', '/icone-512.png',
	'/icone-maskable-512.png', '/apple-touch-icon.png',
]);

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
	// Clone sem cabeçalhos de compressão/tamanho (ver nota do wasm).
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
	// origem): nunca cachear nem interceptar, senão o retorno
	// do redirect do Google pode ser servido velho do cache.
	if (url.pathname.startsWith('/__/')) return;
	// Catálogo dinâmico da loja, saúde e painel: nunca cachear
	// (preço/ativo tem que ser o do servidor agora; offline o
	// jogo usa o cache local dele, não um JSON velho do SW).
	if (url.pathname.startsWith('/loja-catalogo')) return;
	if (url.pathname === '/saude' || url.pathname.startsWith('/dev')) return;
	if (!ARQUIVOS_SHELL.has(url.pathname)) return;
	// Cache-first versionado: visita repetida abre do aparelho,
	// sem rede. Miss (primeira visita/versão nova): rede e guarda.
	evento.respondWith(
		caches.match(request, { ignoreSearch: true }).then((cacheado) => {
			if (cacheado) return cacheado;
			return fetch(request).then((resp) => {
				if (resp.ok) guardar(request, resp);
				return resp;
			});
		})
	);
});
