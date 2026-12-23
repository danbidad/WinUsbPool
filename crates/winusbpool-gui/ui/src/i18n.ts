import type { Language, Theme } from './types';
import ja from '../../locales/ja.json';
import zhCN from '../../locales/zh-CN.json';
import es from '../../locales/es.json';
import de from '../../locales/de.json';
import fr from '../../locales/fr.json';

export type Locale = Exclude<Language, 'auto'>;

const dictionaries: Record<Exclude<Locale, 'en' | 'ko'>, Record<string, string>> = {
  ja,
  'zh-CN': zhCN,
  es,
  de,
  fr,
};

let locale: Locale = 'en';

export function resolveSystemLocale(systemLanguage?: string | null): Locale {
  if (!systemLanguage) return 'en';
  const primary = systemLanguage.trim().toLowerCase().replace(/_/g, '-').split(/[.-]/)[0];
  switch (primary) {
    case 'ko': return 'ko';
    case 'ja': return 'ja';
    case 'zh': return 'zh-CN';
    case 'es': return 'es';
    case 'de': return 'de';
    case 'fr': return 'fr';
    default: return 'en';
  }
}

export function setLocale(language: Language, systemLanguage = navigator.language): void {
  locale = language === 'auto' ? resolveSystemLocale(systemLanguage) : language;
  document.documentElement.lang = locale;
}

export function t(ko: string, en: string): string {
  if (locale === 'ko') return ko;
  if (locale === 'en') return en;
  return dictionaries[locale][en] ?? en;
}

export function unmountLabel(emergency: boolean): string {
  return emergency ? t('비상 언마운트 (로컬 저장)', 'Emergency unmount (save locally)')
    : t('안전 언마운트', 'Safely unmount');
}

export function themeOptions(selected: Theme): string {
  return [
    ['system', t('시스템', 'System')],
    ['light', t('라이트', 'Light')],
    ['dark', t('다크', 'Dark')],
  ].map(([value, label]) => `<option value="${value}" ${value === selected ? 'selected' : ''}>${label}</option>`).join('');
}

export function languageOptions(selected: Language): string {
  return [
    ['auto', t('시스템 언어', 'System language')],
    ['en', 'English'],
    ['ko', '한국어'],
    ['ja', '日本語'],
    ['zh-CN', '简体中文'],
    ['es', 'Español'],
    ['de', 'Deutsch'],
    ['fr', 'Français'],
  ].map(([value, label]) => `<option value="${value}" ${value === selected ? 'selected' : ''}>${label}</option>`).join('');
}
