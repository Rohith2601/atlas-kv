import React, { useState } from 'react';
import { Product, CartItem, FeatureFlag } from '../types';

interface AtlasMartProps {
  configs: Record<string, string>;
  flags: FeatureFlag[];
  lastRevision: number;
}

const CATALOG: Product[] = [
  {
    id: 'prod-1',
    name: 'Atlas Pro Wireless Headset',
    category: 'Audio',
    price: 89,
    rating: 4.9,
    reviews: 124,
    description: 'Ultra-low latency lossless audio with active noise cancellation and 40h battery life.',
    stock: 14,
    badge: 'BESTSELLER',
    features: ['Lossless 2.4GHz', 'ANC Dual-driver', 'Fast USB-C charging'],
  },
  {
    id: 'prod-2',
    name: 'Orbit Mechanical Keyboard',
    category: 'Peripherals',
    price: 119,
    rating: 4.8,
    reviews: 89,
    description: 'Hot-swappable custom tactile switches, anodized aluminum chassis, and RGB per-key illumination.',
    stock: 8,
    badge: 'POPULAR',
    features: ['Hot-swap PCB', 'Aircraft Aluminum', 'QMK/VIA support'],
  },
  {
    id: 'prod-3',
    name: 'Summit Ultralight Mouse',
    category: 'Peripherals',
    price: 59,
    rating: 4.7,
    reviews: 62,
    description: '54g honeycomb design with 26,000 DPI optical sensor and zero-drag paracord cable.',
    stock: 3,
    badge: 'LOW STOCK',
    features: ['54 grams', '26K DPI sensor', 'PTFE virgin skates'],
  },
  {
    id: 'prod-4',
    name: 'Horizon 4K IPS Monitor',
    category: 'Displays',
    price: 349,
    rating: 4.9,
    reviews: 41,
    description: '27-inch 4K UHD 144Hz panel with 99% DCI-P3 color gamut and USB-C 90W power delivery.',
    stock: 5,
    badge: 'PREMIUM',
    features: ['144Hz 4K IPS', 'HDR 600', '90W Power Delivery'],
  },
];

export const AtlasMart: React.FC<AtlasMartProps> = ({ configs = {}, flags = [], lastRevision = 0 }) => {
  const safeConfigs = configs || {};
  const safeFlags = Array.isArray(flags) ? flags : [];
  const [cart, setCart] = useState<CartItem[]>([
    { product: CATALOG[0], quantity: 1 },
  ]);
  const [selectedProduct, setSelectedProduct] = useState<Product | null>(null);
  const [checkingOut, setCheckingOut] = useState(false);
  const [paymentStatus, setPaymentStatus] = useState<string | null>(null);
  const [orderConfirmed, setOrderConfirmed] = useState<any | null>(null);

  // Replicated configuration values from AtlasKV
  const maintenanceMode = safeConfigs['payments/maintenance_mode'] === 'true';
  const newCheckoutUI = safeConfigs['checkout/new_ui'] === 'true';
  const paymentTimeoutSec = parseInt(safeConfigs['payments/payment_timeout'] || '2', 10);
  const freeShippingThreshold = parseFloat(safeConfigs['checkout/free_shipping_threshold'] || '100');
  const recommendationsEnabled = safeConfigs['recommendations/enabled'] !== 'false' && safeFlags.some((f) => f && f.key === 'recommendations' ? f.enabled : true);
  const expressPaymentEnabled = safeFlags.find((f) => f && f.key === 'express_payment')?.enabled ?? false;

  const subtotal = cart.reduce((acc, item) => acc + item.product.price * item.quantity, 0);
  const isFreeShipping = subtotal >= freeShippingThreshold;
  const shippingCost = isFreeShipping ? 0 : 15;
  const total = subtotal + shippingCost;
  const amountToFreeShipping = Math.max(0, freeShippingThreshold - subtotal);

  const addToCart = (product: Product) => {
    setCart((prev) => {
      const existing = prev.find((item) => item.product.id === product.id);
      if (existing) {
        return prev.map((item) =>
          item.product.id === product.id ? { ...item, quantity: item.quantity + 1 } : item
        );
      }
      return [...prev, { product, quantity: 1 }];
    });
  };

  const removeFromCart = (id: string) => {
    setCart((prev) => prev.filter((item) => item.product.id !== id));
  };

  const handlePay = (isExpress = false) => {
    if (maintenanceMode) return;

    setCheckingOut(true);
    setPaymentStatus(`Routing payment to gateway (Timeout simulated: ${paymentTimeoutSec}s)...`);

    setTimeout(() => {
      setCheckingOut(false);
      setPaymentStatus(null);
      setOrderConfirmed({
        id: `ORD-${Math.floor(100000 + Math.random() * 900000)}`,
        items: [...cart],
        total,
        type: isExpress ? 'Express 1-Click Payment' : newCheckoutUI ? 'Modern 3-Step Checkout' : 'Classic Standard Checkout',
        date: new Date().toLocaleTimeString(),
      });
      setCart([]);
    }, paymentTimeoutSec * 1000);
  };

  return (
    <div>
      {/* Live AtlasKV Banner */}
      <div
        style={{
          display: 'flex',
          justifyContent: 'space-between',
          alignItems: 'center',
          background: 'linear-gradient(90deg, rgba(0, 240, 255, 0.08), rgba(59, 130, 246, 0.08))',
          border: '1px solid var(--border-accent)',
          borderRadius: '10px',
          padding: '12px 20px',
          marginBottom: '24px',
        }}
      >
        <div style={{ display: 'flex', alignItems: 'center', gap: '10px' }}>
          <span className="badge badge-leader" style={{ fontSize: '11px' }}>AtlasMart Storefront</span>
          <span style={{ fontSize: '13px', color: 'var(--text-secondary)' }}>
            Application behavior dynamically driven by live AtlasKV consensus state.
          </span>
        </div>
        <div className="mono" style={{ fontSize: '12px', color: 'var(--cyan)', fontWeight: 600 }}>
          Synced with Raft Log Index #{lastRevision || 'current'}
        </div>
      </div>

      {/* Maintenance Mode Lockout Alert */}
      {maintenanceMode && (
        <div
          style={{
            padding: '16px 20px',
            background: 'rgba(244, 63, 94, 0.15)',
            border: '2px solid var(--rose)',
            borderRadius: '10px',
            marginBottom: '24px',
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'space-between',
          }}
        >
          <div>
            <div style={{ fontWeight: 800, fontSize: '15px', color: 'var(--rose)' }}>
              PAYMENTS LOCKED: Maintenance Mode Active
            </div>
            <div style={{ fontSize: '13px', color: '#fff', marginTop: '2px' }}>
              Checkout transactions are paused by cluster configuration (<code className="mono">payments/maintenance_mode = true</code>).
            </div>
          </div>
          <span className="badge badge-down">LOCKED BY ATLAS-KV</span>
        </div>
      )}

      {/* Free Shipping Dynamic Calculator Bar */}
      <div className="card" style={{ marginBottom: '24px', padding: '14px 20px' }}>
        <div style={{ display: 'flex', justifyContent: 'space-between', fontSize: '13px', marginBottom: '8px' }}>
          <span>
            {isFreeShipping ? (
              <b style={{ color: 'var(--emerald)' }}>You unlocked FREE Shipping! ($0.00)</b>
            ) : (
              <span>
                Add <b className="mono" style={{ color: 'var(--cyan)' }}>${amountToFreeShipping.toFixed(2)}</b> more for Free Shipping!
              </span>
            )}
          </span>
          <span className="mono" style={{ color: 'var(--text-muted)' }}>
            Threshold: ${freeShippingThreshold} (replicated config)
          </span>
        </div>
        <div style={{ height: '8px', background: 'rgba(255,255,255,0.08)', borderRadius: '4px', overflow: 'hidden' }}>
          <div
            style={{
              height: '100%',
              width: `${Math.min(100, (subtotal / freeShippingThreshold) * 100)}%`,
              background: isFreeShipping ? 'var(--emerald)' : 'var(--cyan)',
              transition: 'width 0.3s ease',
            }}
          />
        </div>
      </div>

      <div style={{ display: 'grid', gridTemplateColumns: '1.4fr 0.85fr', gap: '24px' }}>
        {/* Left Column: Product Catalog */}
        <div>
          <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: '16px' }}>
            <h3 style={{ fontSize: '18px', fontWeight: 800 }}>Featured Products</h3>
            <span style={{ fontSize: '12px', color: 'var(--text-muted)' }}>Real-time inventory</span>
          </div>

          <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: '16px' }}>
            {CATALOG.map((product) => (
              <div
                key={product.id}
                className="card"
                style={{
                  display: 'flex',
                  flexDirection: 'column',
                  justifyContent: 'space-between',
                  cursor: 'pointer',
                }}
                onClick={() => setSelectedProduct(product)}
              >
                <div>
                  <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: '8px' }}>
                    <span style={{ fontSize: '11px', color: 'var(--text-muted)', textTransform: 'uppercase', fontWeight: 700 }}>
                      {product.category}
                    </span>
                    {product.badge && (
                      <span className="badge badge-follower" style={{ fontSize: '9px', padding: '2px 6px' }}>
                        {product.badge}
                      </span>
                    )}
                  </div>

                  <h4 style={{ fontSize: '15px', fontWeight: 700, marginBottom: '6px' }}>{product.name}</h4>
                  <p style={{ fontSize: '12.5px', color: 'var(--text-secondary)', lineHeight: '1.5', marginBottom: '12px' }}>
                    {product.description}
                  </p>

                  <div style={{ display: 'flex', gap: '6px', flexWrap: 'wrap', marginBottom: '14px' }}>
                    {product.features.map((feat, i) => (
                      <span key={i} style={{ fontSize: '11px', background: 'rgba(255,255,255,0.05)', padding: '2px 6px', borderRadius: '4px', color: 'var(--text-muted)' }}>
                        {feat}
                      </span>
                    ))}
                  </div>
                </div>

                <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', borderTop: '1px solid var(--border-subtle)', paddingTop: '12px' }}>
                  <span className="mono" style={{ fontSize: '18px', fontWeight: 800, color: '#fff' }}>
                    ${product.price}
                  </span>
                  <button
                    className="btn btn-secondary"
                    style={{ padding: '6px 12px', fontSize: '12px' }}
                    onClick={(e) => {
                      e.stopPropagation();
                      addToCart(product);
                    }}
                  >
                    + Add to Cart
                  </button>
                </div>
              </div>
            ))}
          </div>

          {/* Recommendations Component (Driven by recommendations/enabled) */}
          {recommendationsEnabled && (
            <div className="card" style={{ marginTop: '24px', background: 'rgba(0, 240, 255, 0.03)', borderColor: 'rgba(0, 240, 255, 0.2)' }}>
              <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: '12px' }}>
                <div style={{ display: 'flex', alignItems: 'center', gap: '8px' }}>
                  <span className="badge badge-leader" style={{ fontSize: '10px' }}>AI Recommended</span>
                  <h4 style={{ fontSize: '14px', fontWeight: 700 }}>Customers Also Evaluated</h4>
                </div>
                <span className="mono" style={{ fontSize: '11px', color: 'var(--text-muted)' }}>
                  recommendations/enabled = true
                </span>
              </div>
              <div style={{ display: 'flex', gap: '12px' }}>
                <div style={{ flex: 1, padding: '10px', background: 'rgba(8, 12, 20, 0.6)', borderRadius: '6px' }}>
                  <div style={{ fontWeight: 600, fontSize: '13px' }}>Atlas Magnetic Desk Mat</div>
                  <div className="mono" style={{ fontSize: '12px', color: 'var(--cyan)' }}>$29.00</div>
                </div>
                <div style={{ flex: 1, padding: '10px', background: 'rgba(8, 12, 20, 0.6)', borderRadius: '6px' }}>
                  <div style={{ fontWeight: 600, fontSize: '13px' }}>Coiled Aviator Cable (USB-C)</div>
                  <div className="mono" style={{ fontSize: '12px', color: 'var(--cyan)' }}>$24.00</div>
                </div>
              </div>
            </div>
          )}
        </div>

        {/* Right Column: Shopping Cart & Checkout Experience */}
        <div>
          <div className="card" style={{ position: 'sticky', top: '84px' }}>
            <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: '16px' }}>
              <h3 style={{ fontSize: '16px', fontWeight: 700 }}>
                Shopping Cart ({cart.reduce((a, b) => a + b.quantity, 0)})
              </h3>
              <span className={`badge ${newCheckoutUI ? 'badge-leader' : 'badge-follower'}`}>
                {newCheckoutUI ? 'Modern 3-Step UI' : 'Classic UI'}
              </span>
            </div>

            {/* Cart Items List */}
            {cart.length === 0 ? (
              <div style={{ color: 'var(--text-muted)', fontSize: '13px', textAlign: 'center', padding: '30px 0' }}>
                Your cart is empty. Add a product to test the checkout experience.
              </div>
            ) : (
              <div style={{ display: 'flex', flexDirection: 'column', gap: '10px', marginBottom: '16px' }}>
                {cart.map((item) => (
                  <div
                    key={item.product.id}
                    style={{
                      display: 'flex',
                      justifyContent: 'space-between',
                      alignItems: 'center',
                      padding: '10px 12px',
                      background: 'rgba(8, 12, 20, 0.5)',
                      borderRadius: '8px',
                      fontSize: '13px',
                    }}
                  >
                    <div>
                      <div style={{ fontWeight: 600 }}>{item.product.name}</div>
                      <div className="mono" style={{ fontSize: '12px', color: 'var(--text-muted)' }}>
                        Qty: {item.quantity} × ${item.product.price}
                      </div>
                    </div>
                    <div style={{ display: 'flex', alignItems: 'center', gap: '10px' }}>
                      <span className="mono" style={{ fontWeight: 700 }}>
                        ${item.product.price * item.quantity}
                      </span>
                      <button
                        onClick={() => removeFromCart(item.product.id)}
                        style={{ background: 'transparent', border: 'none', color: 'var(--rose)', cursor: 'pointer', fontSize: '14px' }}
                      >
                        ×
                      </button>
                    </div>
                  </div>
                ))}
              </div>
            )}

            {/* Order Totals Summary */}
            <div style={{ borderTop: '1px solid var(--border-subtle)', paddingTop: '14px', marginBottom: '16px', fontSize: '13px', display: 'flex', flexDirection: 'column', gap: '6px' }}>
              <div style={{ display: 'flex', justifyContent: 'space-between', color: 'var(--text-secondary)' }}>
                <span>Subtotal:</span>
                <span className="mono">${subtotal.toFixed(2)}</span>
              </div>
              <div style={{ display: 'flex', justifyContent: 'space-between', color: 'var(--text-secondary)' }}>
                <span>Estimated Shipping:</span>
                <span className="mono" style={{ color: isFreeShipping ? 'var(--emerald)' : '#fff' }}>
                  {isFreeShipping ? 'FREE' : `$${shippingCost.toFixed(2)}`}
                </span>
              </div>
              <div style={{ display: 'flex', justifyContent: 'space-between', fontWeight: 800, fontSize: '16px', color: '#fff', borderTop: '1px solid var(--border-subtle)', paddingTop: '8px', marginTop: '4px' }}>
                <span>Total Amount:</span>
                <span className="mono" style={{ color: 'var(--cyan)' }}>${total.toFixed(2)}</span>
              </div>
            </div>

            {/* Payment Notification / Progress */}
            {paymentStatus && (
              <div
                className="mono"
                style={{
                  padding: '10px 14px',
                  borderRadius: '6px',
                  background: 'rgba(0, 240, 255, 0.1)',
                  color: 'var(--cyan)',
                  fontSize: '12px',
                  marginBottom: '12px',
                  textAlign: 'center',
                }}
              >
                {paymentStatus}
              </div>
            )}

            {/* Checkout Action Buttons */}
            <div style={{ display: 'flex', flexDirection: 'column', gap: '10px' }}>
              {/* Express Payment Button (Driven by express_payment flag) */}
              {expressPaymentEnabled && (
                <button
                  className="btn btn-primary"
                  disabled={checkingOut || maintenanceMode || cart.length === 0}
                  onClick={() => handlePay(true)}
                  style={{
                    background: 'linear-gradient(135deg, #10b981, #059669)',
                    boxShadow: '0 0 15px rgba(16, 185, 129, 0.3)',
                  }}
                >
                  ⚡ Express 1-Click Checkout
                </button>
              )}

              <button
                className="btn btn-primary"
                disabled={checkingOut || maintenanceMode || cart.length === 0}
                onClick={() => handlePay(false)}
              >
                {checkingOut
                  ? 'Processing Gateway...'
                  : maintenanceMode
                  ? 'Payments Disabled (Maintenance)'
                  : newCheckoutUI
                  ? 'Proceed to Modern Checkout →'
                  : 'Pay Now ($' + total.toFixed(2) + ')'}
              </button>
            </div>

            <div style={{ marginTop: '14px', fontSize: '11px', color: 'var(--text-muted)', lineHeight: '1.4' }}>
              Dynamic Flags: <code className="mono">express_payment = {expressPaymentEnabled ? 'true' : 'false'}</code>, <code className="mono">checkout/new_ui = {newCheckoutUI ? 'true' : 'false'}</code>
            </div>
          </div>
        </div>
      </div>

      {/* Order Confirmation Modal */}
      {orderConfirmed && (
        <div
          style={{
            position: 'fixed',
            inset: 0,
            background: 'rgba(4, 7, 13, 0.85)',
            backdropFilter: 'blur(8px)',
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'center',
            zIndex: 100,
          }}
        >
          <div className="card" style={{ maxWidth: '440px', width: '90%', padding: '28px', border: '1px solid var(--emerald)' }}>
            <div style={{ display: 'flex', alignItems: 'center', gap: '10px', color: 'var(--emerald)', marginBottom: '12px' }}>
              <svg width="28" height="28" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2.5">
                <path d="M22 11.08V12a10 10 0 1 1-5.93-9.14" />
                <polyline points="22 4 12 14.01 9 11.01" />
              </svg>
              <h3 style={{ fontSize: '18px', fontWeight: 800 }}>Order Confirmed!</h3>
            </div>
            <p style={{ fontSize: '13px', color: 'var(--text-secondary)', marginBottom: '16px' }}>
              Thank you for shopping at AtlasMart. Your simulated order was processed through the AtlasKV configuration engine.
            </p>
            <div style={{ padding: '12px', background: 'rgba(8, 12, 20, 0.7)', borderRadius: '8px', fontSize: '12px', display: 'flex', flexDirection: 'column', gap: '6px', marginBottom: '20px' }}>
              <div style={{ display: 'flex', justifyContent: 'space-between' }}>
                <span style={{ color: 'var(--text-muted)' }}>Order ID:</span>
                <span className="mono" style={{ color: '#fff' }}>{orderConfirmed.id}</span>
              </div>
              <div style={{ display: 'flex', justifyContent: 'space-between' }}>
                <span style={{ color: 'var(--text-muted)' }}>Checkout Flow:</span>
                <span style={{ color: 'var(--cyan)' }}>{orderConfirmed.type}</span>
              </div>
              <div style={{ display: 'flex', justifyContent: 'space-between' }}>
                <span style={{ color: 'var(--text-muted)' }}>Total Charged:</span>
                <span className="mono" style={{ fontWeight: 700, color: 'var(--emerald)' }}>${orderConfirmed.total.toFixed(2)}</span>
              </div>
            </div>
            <button className="btn btn-primary" style={{ width: '100%' }} onClick={() => setOrderConfirmed(null)}>
              Continue Shopping
            </button>
          </div>
        </div>
      )}

      {/* Product Detail Modal */}
      {selectedProduct && (
        <div
          style={{
            position: 'fixed',
            inset: 0,
            background: 'rgba(4, 7, 13, 0.85)',
            backdropFilter: 'blur(8px)',
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'center',
            zIndex: 100,
          }}
          onClick={() => setSelectedProduct(null)}
        >
          <div
            className="card"
            style={{ maxWidth: '480px', width: '90%', padding: '28px' }}
            onClick={(e) => e.stopPropagation()}
          >
            <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'flex-start', marginBottom: '14px' }}>
              <div>
                <span style={{ fontSize: '11px', color: 'var(--cyan)', textTransform: 'uppercase', fontWeight: 700 }}>
                  {selectedProduct.category}
                </span>
                <h3 style={{ fontSize: '18px', fontWeight: 800, marginTop: '2px' }}>{selectedProduct.name}</h3>
              </div>
              <button
                onClick={() => setSelectedProduct(null)}
                style={{ background: 'transparent', border: 'none', color: 'var(--text-muted)', fontSize: '20px', cursor: 'pointer' }}
              >
                ×
              </button>
            </div>

            <p style={{ fontSize: '13.5px', color: 'var(--text-secondary)', lineHeight: '1.6', marginBottom: '16px' }}>
              {selectedProduct.description}
            </p>

            <div style={{ marginBottom: '20px' }}>
              <div style={{ fontSize: '12px', fontWeight: 700, textTransform: 'uppercase', color: 'var(--text-muted)', marginBottom: '8px' }}>
                Technical Specifications
              </div>
              <div style={{ display: 'flex', flexDirection: 'column', gap: '6px' }}>
                {selectedProduct.features.map((feat, i) => (
                  <div key={i} style={{ display: 'flex', alignItems: 'center', gap: '8px', fontSize: '13px' }}>
                    <span style={{ color: 'var(--cyan)' }}>✓</span>
                    <span>{feat}</span>
                  </div>
                ))}
              </div>
            </div>

            <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', borderTop: '1px solid var(--border-subtle)', paddingTop: '16px' }}>
              <span className="mono" style={{ fontSize: '22px', fontWeight: 800 }}>${selectedProduct.price}</span>
              <button
                className="btn btn-primary"
                onClick={() => {
                  addToCart(selectedProduct);
                  setSelectedProduct(null);
                }}
              >
                Add to Cart
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
};
