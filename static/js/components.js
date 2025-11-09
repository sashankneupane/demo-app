// Reusable components and utilities for Laakhay Data Demo App
(function() {
    'use strict';

// Format utilities
const formatNumber = (value, decimals = 2) => {
    if (value === null || value === undefined || isNaN(value)) return '--';
    return new Intl.NumberFormat('en-US', {
        minimumFractionDigits: decimals,
        maximumFractionDigits: decimals
    }).format(value);
};

const formatCurrency = (value) => {
    if (value === null || value === undefined || isNaN(value)) return '$--';
    if (value >= 1e9) return '$' + (value / 1e9).toFixed(2) + 'B';
    if (value >= 1e6) return '$' + (value / 1e6).toFixed(2) + 'M';
    if (value >= 1e3) return '$' + (value / 1e3).toFixed(2) + 'K';
    return '$' + formatNumber(value, 0);
};

const formatLargeNumber = (value) => {
    if (value === null || value === undefined || isNaN(value)) return '--';
    if (value >= 1e9) return (value / 1e9).toFixed(2) + 'B';
    if (value >= 1e6) return (value / 1e6).toFixed(2) + 'M';
    if (value >= 1e3) return (value / 1e3).toFixed(2) + 'K';
    return formatNumber(value, 0);
};

const formatTime = (timestamp) => {
    if (!timestamp) return '--:--:--';
    const date = new Date(timestamp);
    return date.toLocaleTimeString('en-US', { hour12: false });
};

// Chart configuration presets
const chartDefaults = {
    responsive: true,
    maintainAspectRatio: false,
    resizeDelay: 0,
    animation: {
        duration: 0 // Disable animations for real-time updates
    },
    interaction: {
        intersect: false,
        mode: 'index'
    },
    plugins: {
        legend: {
            display: false
        },
        tooltip: {
            enabled: true,
            backgroundColor: 'rgba(17, 24, 39, 0.95)',
            titleColor: '#fff',
            bodyColor: '#D1D5DB',
            borderColor: 'rgba(59, 130, 246, 0.5)',
            borderWidth: 1,
            padding: 10,
            displayColors: true,
            cornerRadius: 6,
            titleFont: { size: 12, weight: 'bold' },
            bodyFont: { size: 11 },
            boxPadding: 6
        }
    },
    scales: {
        x: {
            ticks: { 
                color: '#6B7280', 
                font: { size: 9 },
                maxRotation: 0,
                padding: 4
            },
            grid: { 
                color: 'rgba(75, 85, 99, 0.2)', 
                drawBorder: false,
                lineWidth: 0.5
            },
            border: {
                display: false
            }
        },
        y: {
            ticks: { 
                color: '#6B7280', 
                font: { size: 9 },
                padding: 4
            },
            grid: { 
                color: 'rgba(75, 85, 99, 0.2)', 
                drawBorder: false,
                lineWidth: 0.5
            },
            border: {
                display: false
            }
        }
    }
};

// Create compact line chart with gradient fill
function createCompactLineChart(ctx, data, color = 'rgb(59, 130, 246)') {
    // Create gradient for fill
    const gradient = ctx.createLinearGradient(0, 0, 0, ctx.canvas.height || 200);
    const rgbaColor = color.replace('rgb', 'rgba').replace(')', ', 0.15)');
    const rgbaColorLight = color.replace('rgb', 'rgba').replace(')', ', 0.05)');
    gradient.addColorStop(0, rgbaColor);
    gradient.addColorStop(1, rgbaColorLight);
    
    return new Chart(ctx, {
        type: 'line',
        data: {
            labels: data.labels || [],
            datasets: [{
                data: data.values || [],
                borderColor: color,
                backgroundColor: gradient,
                borderWidth: 2,
                fill: true,
                tension: 0.4,
                pointRadius: 0,
                pointHoverRadius: 4,
                pointHoverBorderWidth: 2,
                pointHoverBorderColor: color,
                pointHoverBackgroundColor: '#fff',
                pointBackgroundColor: color,
                borderJoinStyle: 'round',
                borderCapStyle: 'round'
            }]
        },
        options: {
            ...chartDefaults,
            elements: {
                point: { 
                    radius: 0,
                    hoverRadius: 4
                },
                line: {
                    borderJoinStyle: 'round',
                    borderCapStyle: 'round'
                }
            },
            layout: {
                padding: {
                    top: 4,
                    bottom: 4,
                    left: 4,
                    right: 4
                }
            }
        }
    });
}

// Create compact bar chart with elegant styling
function createCompactBarChart(ctx, data, colors = ['rgba(59, 130, 246, 0.8)']) {
    // Process datasets to add gradients if single dataset
    let processedDatasets = data.datasets;
    if (!processedDatasets && data.values) {
        // Single dataset - create gradient
        const gradient = ctx.createLinearGradient(0, 0, 0, ctx.canvas.height || 200);
        const baseColor = colors[0];
        gradient.addColorStop(0, baseColor.replace('0.8', '1'));
        gradient.addColorStop(1, baseColor.replace('0.8', '0.6'));
        
        processedDatasets = [{
            data: data.values || [],
            backgroundColor: gradient,
            borderColor: baseColor.replace('0.8', '1'),
            borderWidth: 0,
            borderRadius: 4,
            borderSkipped: false
        }];
    } else if (processedDatasets) {
        // Multiple datasets - enhance with borders and rounded corners
        processedDatasets = processedDatasets.map((ds, idx) => ({
            ...ds,
            backgroundColor: ds.backgroundColor || colors[idx % colors.length],
            borderColor: ds.backgroundColor ? ds.backgroundColor.replace('0.8', '1').replace('rgba', 'rgb').replace(', 0.8)', ')') : colors[idx % colors.length],
            borderWidth: 0,
            borderRadius: 4,
            borderSkipped: false
        }));
    }
    
    return new Chart(ctx, {
        type: 'bar',
        data: {
            labels: data.labels || [],
            datasets: processedDatasets || []
        },
        options: {
            ...chartDefaults,
            barThickness: 'flex',
            maxBarThickness: 30,
            categoryPercentage: 0.7,
            barPercentage: 0.9,
            layout: {
                padding: {
                    top: 4,
                    bottom: 4,
                    left: 4,
                    right: 4
                }
            }
        }
    });
}

// Provider badge component
function getProviderBadge(provider) {
    const badges = {
        'binance': '<span class="px-1 py-0.5 text-xs rounded bg-yellow-900 text-yellow-200">B</span>',
        'bybit': '<span class="px-1 py-0.5 text-xs rounded bg-blue-900 text-blue-200">Y</span>',
        'okx': '<span class="px-1 py-0.5 text-xs rounded bg-green-900 text-green-200">O</span>',
        'hyperliquid': '<span class="px-1 py-0.5 text-xs rounded bg-purple-900 text-purple-200">H</span>',
        'kraken': '<span class="px-1 py-0.5 text-xs rounded bg-orange-900 text-orange-200">K</span>'
    };
    return badges[provider?.toLowerCase()] || '';
}

// Compact stat card component
function createStatCard(id, label, value, icon = null, color = 'text-white') {
    return `
        <div class="bg-gray-800 rounded border border-gray-700 p-2">
            <div class="flex items-center justify-between">
                <div class="flex-1">
                    <div class="text-xs text-gray-400">${label}</div>
                    <div class="text-lg font-bold ${color}" id="${id}">${value}</div>
                </div>
                ${icon ? `<i class="${icon} text-xl text-gray-600"></i>` : ''}
            </div>
        </div>
    `;
}

// Export for use in templates
window.LaakhayComponents = {
    formatNumber,
    formatCurrency,
    formatLargeNumber,
    formatTime,
    createCompactLineChart,
    createCompactBarChart,
    getProviderBadge,
    createStatCard,
    chartDefaults
};

})(); // End IIFE

