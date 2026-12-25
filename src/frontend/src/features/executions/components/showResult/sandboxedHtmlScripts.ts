// Static HTML injected into sandboxed (srcdoc) previews. Kept verbatim: the
// whitespace inside the init script is part of the document the iframe renders.

/** Content-Security-Policy meta tag injected at the top of every sandboxed document. */
export const SANDBOX_CSP_META = `<meta http-equiv="Content-Security-Policy" content="default-src 'self' 'unsafe-inline'; img-src data: blob:; connect-src 'none';">`;

/** History/location polyfills and layout reset injected before any library script. */
export const SANDBOX_INIT_SCRIPT = `
        <script>
          // Polyfill for History API in sandboxed iframe
          (function() {
            // Store the original methods if they exist
            const originalPushState = window.history.pushState;
            const originalReplaceState = window.history.replaceState;

            // Override history methods to prevent errors in sandboxed context
            try {
              window.history.pushState = function(state, title, url) {
                try {
                  // Try to call the original method
                  return originalPushState.apply(window.history, arguments);
                } catch (e) {
                  // Silently fail if not allowed in sandbox
                  console.debug('pushState blocked in sandbox:', e.message);
                }
              };

              window.history.replaceState = function(state, title, url) {
                try {
                  // Try to call the original method
                  return originalReplaceState.apply(window.history, arguments);
                } catch (e) {
                  // Silently fail if not allowed in sandbox
                  console.debug('replaceState blocked in sandbox:', e.message);
                }
              };

              // Also handle popstate events that might cause issues
              window.addEventListener('error', function(e) {
                if (e.message && e.message.includes('history')) {
                  e.preventDefault();
                  console.debug('History-related error prevented:', e.message);
                }
              }, true);
            } catch (e) {
              // Even the override might fail in some strict contexts
              console.debug('Could not override history methods:', e.message);
            }

            // For libraries that check for history API support
            if (!window.history.state) {
              try {
                Object.defineProperty(window.history, 'state', {
                  get: function() { return null; },
                  configurable: true
                });
              } catch (e) {
                // Ignore if we can't define the property
              }
            }

            // Handle location.hash for navigation-based libraries
            let virtualHash = '';
            try {
              Object.defineProperty(window.location, 'hash', {
                get: function() { return virtualHash; },
                set: function(value) {
                  virtualHash = value;
                  // Trigger hashchange event for libraries that listen to it
                  window.dispatchEvent(new HashChangeEvent('hashchange'));
                },
                configurable: true
              });
            } catch (e) {
              // If we can't override location.hash, that's okay
            }
          })();
        </script>
        <style>
          /* Responsive scaling for iframe content */
          html, body {
            margin: 0 !important;
            padding: 0 !important;
            width: 100% !important;
            height: 100% !important;
            overflow: auto !important;
          }

          /* Ensure content fits viewport */
          body > *:first-child:not(script):not(style) {
            max-width: 100% !important;
            max-height: 100vh !important;
          }
        </style>
        <script>
          // Basic iframe initialization - no library-specific code
          (function() {
            // Ensure iframe content is properly sized
            if (document.readyState === 'complete' || document.readyState === 'interactive') {
              // Content already loaded
              if (document.body) {
                document.body.style.margin = '0';
                document.body.style.padding = '0';
              }
            } else {
              // Wait for content to load
              window.addEventListener('DOMContentLoaded', function() {
                if (document.body) {
                  document.body.style.margin = '0';
                  document.body.style.padding = '0';
                }
              });
            }
          })();
        </script>
      `;
