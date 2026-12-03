import matplotlib
# ¡IMPORTANTE! Forzar el backend 'pgf' ANTES de importar pyplot
matplotlib.use('pgf') 

import matplotlib.pyplot as plt
from cycler import cycler

def configure_matplotlib():
    plt.style.use('default')
    
    color_blind_palette = [
        '#E69F00', '#56B4E9', '#009E73', '#F0E442',
        '#0072B2', '#D55E00', '#CC79A7'
    ]

    rcparams = {
        # --- Configuración del backend y LaTeX ---
        'text.usetex': True,
        'pgf.texsystem': 'pdflatex',  # Usar pdflatex es más seguro para paquetes de fuentes
        'pgf.rcfonts': False,         # Evita que Matplotlib imponga sus fuentes
        
        # Preámbulo exacto usando los paquetes de la clase odj-journal
        'pgf.preamble': '\n'.join([
            r'\usepackage[scaled=0.97]{fbb}',         # Fuente serif principal
            r'\usepackage[semibold]{sourcesanspro}',  # Fuente sans-serif
            r'\usepackage{sansmath}',                 # Matemáticas sans-serif
            r'\usepackage[italic,eulergreek]{mathastext}', # Matemáticas con fuente de texto
            r'\usepackage{amsmath, amssymb}',
            r'\usepackage{siunitx}',
        ]),

        # Tamaño de figura
        'figure.figsize': (3.5, 2.8),
        'figure.dpi': 100,
        'figure.facecolor': 'white',
        
        # Ejes
        'axes.labelsize': 10,
        'axes.labelweight': 'normal',
        'axes.linewidth': 0.8,
        'axes.edgecolor': 'black',
        'axes.facecolor': 'white',
        
        # Ticks
        'xtick.direction': 'in',
        'ytick.direction': 'in',
        'xtick.major.size': 4,
        'ytick.major.size': 4,
        'xtick.minor.size': 2,
        'ytick.minor.size': 2,
        'xtick.labelsize': 9,
        'ytick.labelsize': 9,
        
        # Líneas
        'lines.linewidth': 1.5,
        'lines.markersize': 6,
        
        # Leyenda
        'legend.fontsize': 9,
        'legend.frameon': False,
        'legend.loc': 'best',
        
        # Guardado
        'savefig.dpi': 300,
        'savefig.bbox': 'tight',
        'savefig.pad_inches': 0.05,

        # Fuentes de reserva en caso de que usetex se desactive
        'font.family': 'serif',
        'font.serif': ['FBB', 'Times New Roman', 'DejaVu Serif'],
    }
    
    rcparams['axes.prop_cycle'] = cycler(color=color_blind_palette)
    plt.rcParams.update(rcparams)

# Llama a la función para aplicar la configuración
# configure_matplotlib()