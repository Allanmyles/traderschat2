
              window.__pwaPrompt = null;
              window.addEventListener('beforeinstallprompt', function(e) {
                e.preventDefault();
                window.__pwaPrompt = e;
                console.log('[PWA] Install prompt captured');
              });
              window.addEventListener('appinstalled', function() {
                console.log('[PWA] App installed');
                window.__pwaPrompt = null;
              });
              if ('serviceWorker' in navigator) {
                navigator.serviceWorker.register('/sw.js')
                  .then(function(r) { console.log('[PWA] SW registered, scope:', r.scope); })
                  .catch(function(e) { console.log('[PWA] SW registration failed:', e); });
              }
            