import type { Language, Theme } from './types';

let locale: 'ko' | 'en' = 'ko';

export function setLocale(language: Language, systemLanguage = navigator.language): void {
  locale = language === 'auto' ? (systemLanguage.toLowerCase().startsWith('ko') ? 'ko' : 'en') : language;
  document.documentElement.lang = locale;
}

export function t(ko: string, en: string): string {
  return locale === 'ko' ? ko : en;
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
    ['ko', '한국어'],
    ['en', 'English'],
  ].map(([value, label]) => `<option value="${value}" ${value === selected ? 'selected' : ''}>${label}</option>`).join('');
}
